# Loom Lite

[ClickHouse Loom](https://github.com/ClickHouse/loom) for one user on this machine:
long-term memory, document search and a code index for AI agents, with the dashboard,
the HTTP API and the MCP endpoint. It runs on an embedded ClickHouse engine (chDB): no
Docker, no database to run, and no API key needed to start.

> **This is not an officially supported ClickHouse product.** [Details](https://github.com/ClickHouse/loom/blob/main/README.md#support)

## Run it

Both the Python and npm commands install the embedded engine (`chdb-core`)
automatically. Loom publishes both packages once the required engine release
is on PyPI.

With Node.js 22.15 or later in the 22 series, or 23.11 or later, run

```bash
npx @clickhouse/loom-lite
```

The first run uses the system `tar` to unpack uv and installs Python 3.13 and
the matching Lite package under `~/.loom/runtimes`. Each release has its own
executable. Later runs reuse it.

With uv, run

```bash
uvx --python 3.13 clickhouse-loom-lite
```

With pipx, install it once and run it whenever you need it.

```bash
pipx install --python 3.13 clickhouse-loom-lite
clickhouse-loom-lite
```

It runs on Python 3.12 or 3.13, which `--python` names whatever Python the machine
runs by default. Lite needs a machine with at least 4 GiB of memory. Loom answers on
`http://127.0.0.1:7777`: the dashboard at `/`, the API at `/v1/<op>` and MCP at `/mcp`.
Its data stays in `~/.loom/lite` (or `LOOM_CHDB_PATH`); to back it up, stop Lite and
copy the directory and the settings it starts with
([backup and recovery](https://github.com/ClickHouse/loom/blob/main/docs/operations/backup-and-recovery.md#loom-lite)).
`--path` names another directory, `--port` another port, and `--open` opens the
dashboard once Loom is up. A second start on the same directory prints the running
one's URL; a port where another Loom answers is refused.

Connect Claude Code:

```bash
claude mcp add --transport http loom http://127.0.0.1:7777/mcp -s user
```

## A throwaway instance for tests

`--ephemeral` starts a Loom that keeps nothing: it serves a new temporary directory on
a free port and removes the directory when it stops. Use it in a test suite, a CI job
or an evaluation run. Any number run side by side, and none touches `~/.loom/lite`.

```bash
rm -f ./loom.json    # a killed run's file would name a Loom that is gone
clickhouse-loom-lite --ephemeral --ready-file ./loom.json &
lite=$!
until [ -f ./loom.json ]; do kill -0 "$lite" || exit 1; sleep 0.5; done
url=$(python3 -c 'import json; print(json.load(open("loom.json"))["url"])')
curl -fsS "$url/v1/health"
kill "$lite"; wait "$lite"    # Lite stops, then removes its directory and ./loom.json
```

`--ready-file` is written once Loom serves and holds `url`, `port`, `path`, `pid` and
`server_pid`. `--port 0` takes a free port without `--ephemeral`, for a directory you
keep. From Python, `loom.lite.ephemeral()` starts one for a block and stops it with
the block, as in this pytest fixture:

```python
import asyncio

import pytest
from loom import Agent, lite


@pytest.fixture(scope="session")
def loom_url():
    with lite.ephemeral() as url:
        yield url


def test_a_memory_is_found(loom_url):
    async def found():
        async with Agent(namespace="test", base_url=loom_url) as agent:
            await agent.memory.set("deploy_window", "Deploys run on Tuesday and Thursday.")
            return await agent.memory.search("which days do deploys run")

    assert asyncio.run(found())
```

`loom.lite.ephemeral()` also stops Loom when the test process is killed: Loom holds a
pipe from it. A caller in another language gets the same with `--stop-on-stdin-close`
and a pipe to Loom's standard input, which stops Loom when the pipe closes.

An ephemeral start reads its settings from the environment. Its directory holds a
`loom.env` only when `--local-llm ollama`, or `LOOM_LOCAL_MODELS=ollama` with no LLM
chosen, writes the local-LLM preset there, for that run alone
(`lite.ephemeral(local_llm="ollama")` passes the option). It sends no adoption
report unless `LOOM_ADOPTION_TELEMETRY_ENABLED` is set (or
`adoption_telemetry_enabled`, in a settings file). The embedding
model stays in `~/.loom/models` (`LOOM_LOCAL_EMBEDDING_MODEL_DIR`), so only the first
start downloads it.

## Start at login

For a solo coding agent that needs Loom across sessions, install the user service
on Windows x86_64, macOS or Linux with `systemd --user`. Stop any foreground Lite
on the same directory first. Run the commands as your own user. On Windows,
use a normal PowerShell window.

```bash
npx @clickhouse/loom-lite service install
npx @clickhouse/loom-lite service status
npx @clickhouse/loom-lite service logs --follow
```

To upgrade the service, run `npx @clickhouse/loom-lite@latest service install`
with the same path and port. With a persistent Python installation such as
pipx, use the same commands with `clickhouse-loom-lite`.

```bash
clickhouse-loom-lite service install
clickhouse-loom-lite service status
clickhouse-loom-lite service logs --follow
```

Install waits for readiness and prints the loopback URL and where to find the logs.
Use `service install --path DIR --port PORT` to change the directory or port.
Save settings and keys in `loom.env` in that directory and run
`service restart` to read them. The service definition does not copy your shell
environment.

Use `service stop` and `service start` for a temporary stop.
`service uninstall` stops the service and removes its login entry. Your data,
settings and key stay in place. Prefix each command with
`npx @clickhouse/loom-lite` or `clickhouse-loom-lite`, as above.

On Windows, install starts Lite immediately and adds a shortcut to your
Startup folder. It runs without a console at sign-in and writes to
`logs/lite.log` in the data directory. Keep the Python environment that you
used to install the service. Run `service install` again after switching
environments. To run Lite in a terminal, omit `service` altogether.

## Models

Loom Lite embeds on the CPU with a local model, `bge-small-en-v1.5` (384 dimensions),
downloaded once into `~/.loom/models`. Memory extraction and reranking use an LLM: set
`OPENAI_API_KEY` or `ANTHROPIC_API_KEY` before you start, run a local model through an
OpenAI-compatible server with `LOOM_LLM_PROVIDER=local`, or save a key under Settings →
Models & keys in the dashboard. Without one, Loom stores and searches what agents
write; extracting memories from conversations needs the LLM, and `/v1/health` lists
the missing key as a problem until one is set.

Everything is a setting, from the environment, `loom.env` in the data directory
(`~/.loom/lite/loom.env`) or the dashboard; Ask AI's provider, model and local model
server change while it runs, under Admin → Settings. To change
the embedder, choose it under Settings → Models & keys: `local:bge-base` (768
dimensions) or `local:minilm` on your machine, or a hosted model such as
`text-embedding-3-large` with its key. Loom rebuilds the stored vectors, and requests
wait until the rebuild finishes. `LOOM_EMBEDDING_MODEL` chooses the embedder of a new
data directory, and `LOOM_LLM_MODEL` the LLM.

Ask AI, the dashboard's chat, runs `qwen3:8b` on [Ollama](https://ollama.com) on your
machine, free: install Ollama and run `ollama pull qwen3:8b` (a 5.2 GB download, about
9.5 GB of memory while it answers). `LOOM_ASSISTANT_PROVIDER` and `LOOM_ASSISTANT_MODEL`
choose another model, hosted or local.

To run extraction and Loom's other model jobs on Ollama too, with no key, start Lite
with `--local-llm ollama`: it writes the local-LLM preset, the one `install.sh` writes
for the Docker stack, into `loom.env`, and names the model to pull.
`LOOM_LOCAL_MODELS=ollama` writes it too, but only on the first start of a new data
directory with no `LOOM_LLM_PROVIDER` in Lite's environment (an empty one included), no
non-empty `LOOM_LLM_PROVIDER`, `LOOM_LLM_MODEL`, `OPENAI_API_KEY` or `ANTHROPIC_API_KEY`
in it or in `loom.env`, and no provider or model in the YAML file `LOOM_SETTINGS_FILE`
names, so a start that repeats it keeps your edits. A key alone chooses its provider:
with one in Lite's environment, it writes nothing and extraction runs on that provider.
A key only in `loom.env` also stops the write, though the server Lite starts does not
choose its provider from it ([what to
set](https://github.com/ClickHouse/loom/blob/main/docs/getting-started/models-and-keys.md#on-loom-lite)).
A `LOOM_LLM_PROVIDER` that names a provider other than `local`, or is empty, in Lite's
environment wins over `loom.env`, so it stops a `--local-llm ollama` start with exit 2,
and `LOOM_LOCAL_MODELS=ollama` writes nothing and says to unset it, then start with the
option. A `LOOM_LLM_MODEL` there alone runs on the preset's provider: the option writes
the preset and says that the model's variable wins over `loom.env`.

The first start of a new data directory, run from a terminal, asks when Ollama is
running and no LLM is set; a start from the SDK, the user service or the background of
a shell never asks, nor does `--local-llm off`, `--ephemeral` or `--stop-on-stdin-close`.

Run Ollama with `OLLAMA_CONTEXT_LENGTH=32768`, since extraction prompts are longer than
its default window. Ask AI keeps `qwen3:8b`, so Ollama loads both models, about 18 GB
of memory at that window; `LOOM_LLM_MODEL=qwen3:8b` in `loom.env` runs one model for
both.

With the user service running, run Lite once more with `--local-llm ollama` and with
`--path` set to the `Data:` directory that `service status` prints, then
`service restart`; with the service stopped, that command starts Lite in the foreground.
[Models and keys](https://github.com/ClickHouse/loom/blob/main/docs/getting-started/models-and-keys.md#on-loom-lite)
says when Lite writes the preset or asks, including with `LOOM_ENV_FILE` set, and how
its lines differ from the installer's.

## Platforms

macOS 14 or later on Apple silicon, and Linux on x86_64 or arm64 with glibc 2.28 or
later and Landlock (which the document extractor's sandbox needs), with Python 3.12 or
3.13. Scanned pages are read once Tesseract is installed
(`apt install libtesseract5 tesseract-ocr-eng`, or `brew install tesseract`).

On Windows x86_64 use Python 3.12.4 or later in the 3.12 or 3.13 series. Keep the
store in a private local directory. Document extraction requires AppContainer. Use
WSL 2 for repository indexing, instance transfers and OCR.

[Loom Lite](https://github.com/ClickHouse/loom/blob/main/docs/architecture/loom-lite.md)
covers its settings, the document extractor, sign-in and telemetry.
