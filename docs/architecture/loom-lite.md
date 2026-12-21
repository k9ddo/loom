---
seo:
  title: Loom Lite on embedded chDB
---

# Loom Lite: the server on embedded chDB

Loom Lite is the Loom server with its ClickHouse engine running inside the server
process, through chDB, instead of on a ClickHouse server. It is for one user on one
machine: memory shared by every coding-agent session, a code index of their own
repositories, and the dashboard, with no Docker and no database to run. A team runs the
full server. A git repository can hold its memory and restore it on another machine
([keep memory in a git repository](../features/integrations/okf.md#keep-memory-in-a-git-repository)).

`loom lite` starts it, and the `clickhouse-loom-lite` package installs it with
everything it runs. That package is published once the chdb-core release it pins
(`server.core.chdb.MIN_CHDB_CORE`) is on PyPI: no install of Lite resolves before then,
and from a checkout `loom lite` needs that chdb-core installed. `LOOM_STORAGE=chdb` selects
the engine, and `LOOM_CHDB_PATH` (`~/.loom/lite` by default) names the directory that
holds its data.

`npx @clickhouse/loom-lite` starts the same supervisor. The launcher in
`lite/npm` verifies the platform's uv archive against a pinned SHA-256 digest,
then uses uv to install Python 3.13 and the Lite wheel at the npm package's
version. It keeps the executable under `~/.loom/runtimes/<platform>/<version>`
so clearing the npm cache leaves a login service working.

## One code path

Lite changes the transport, not the statements. Every statement goes through
`server/core/ch.py` and clickhouse-connect's codec, as on a server: clickhouse-connect's
chDB client reads Native output and writes Native inserts exactly as its HTTP client
does. The ops, the store modules, the migrations and the workers are the server's own,
so a statement that works on a server and fails on Lite is a Lite bug.

clickhouse-connect's chDB client is synchronous. `server.core.chdb.AsyncChdbClient`
gives `server/core/ch.py` the async surface it calls: each call takes an idle client (a
chDB connection with its own session) and runs on a worker thread, so the event loop
never waits on the engine. At most `LOOM_CH_POOL_MAXSIZE` statements (32 when it is 0), plus the
streaming and heartbeat slots, run at once. The migration runner, the preflight and the
OTel exporters use the synchronous client directly (`server.core.chdb.sync_client`).
No operator runs the table rebuild tool before a Lite boot, so a migration that changes a
table's sort or partition key copies the table's rows at boot, which a server never does
([migrations](../development/migrations.md#changing-a-sort-key-or-a-partition-key)). The
copy is one `INSERT ... SELECT` inside the boot migration, so the server serves only once
it is done. It takes time in proportion to the table, which for `loom.code_chunks` is the
whole code index with its embeddings, and needs free disk about the table's size until
the old table is dropped. A boot that runs out of disk fails, and the next boot drops the
partial copy and starts again.

- **Streaming reads.** A streaming read opens a connection of its own with the
  statement's settings as that connection's session settings, and closes it with the
  stream; it keeps its own thread, because chDB reads a stream on the thread that
  opened it. Each block reaches the caller as the engine produces it, as on a server,
  and a caller that stops reading closes the stream without the event loop waiting on
  the read in flight. A format outside clickhouse-connect's stream-safe list (Native,
  TSV, CSV, RowBinary, JSONEachRow), `RawBLOB` among them, is read whole before its
  first chunk, so a `RawBLOB` original kept in ClickHouse arrives in one piece.
- **Statement ids.** chDB takes no `query_id` and names each statement itself, so spans
  carry no `ch.query_id`. Each statement carries Loom's id (`<request_id>:<n>:<nonce>`
  in a request, a fresh one outside) as the custom setting `loom_query_id` instead.
  `system.query_log` and `system.processes` show it quoted in `Settings`; a request's
  statements are found by `log_comment` (`'<op> <request_id>'`), as on a server.
- **Cancellation.** A caller that stops waiting (a timeout or a cancelled request) gets
  its statement killed (`KILL QUERY` by its `loom_query_id`, from a connection kept for
  kills), and a statement that has not started never runs. Its slot frees when the
  statement ends.
- **Async inserts.** chDB starts no asynchronous insert queue. An `async_insert=1` insert is
  written before it returns and makes a part of its own, and a fire-and-forget write
  (`wait_for_async_insert=0`) waits for its insert. So an op's audit row, which a server
  queues without waiting for its flush, is written in a task after the answer
  (`audit.emit_unawaited`); with 256 such tasks in flight the next call waits for its row,
  and shutdown waits up to 5 s for the rest. The rebuild tools skip the queue flush
  (`server.core.schema.table_rebuild.flush_async_queue`).
- **Running statements.** The provider-switch drain counts a participant's running
  statements by the tag in their HTTP `User-Agent`, which chDB has none of. On Lite,
  every statement in `system.processes` but the engine's refreshes of refreshable
  materialized views is the serving process's, and another participant has none
  (`server.insights.store.provider_participants`). Only the process holding the data
  directory can write to this engine. A model change waits for that process to
  acknowledge the exact transition. Registrations from another boot or a restored
  copy cannot block it, even on Windows where the host supplies no retirement proof.

Each connection takes a server's `mutations_sync = 0`, where chDB's default of 1 would
hold every `ALTER … UPDATE` or `DELETE` until its mutation ends. `/v1/admin/schema.status` does not expect the
analyst user's event views on Lite, which has no analyst user.

chDB has no request body, so two statements a server reads from one are run another way,
each on a single connection. External data becomes temporary tables of the files' names
for the statement. A guarded insert (a carried batch, or one sent under a lease), which a
server reads through `input()` and lands only while its column fence and start deadline
hold, stages its rows in a temporary table and selects them from it under the same guard
(`AsyncChdbClient.fenced_insert`), so the guard is judged when that statement starts, as
on a server. The engine's refusal reaches Loom without the HTTP driver's prefix, and
`server.core.ch_errors.is_throw_if_refusal` reads it as a server's: a late send and a
moved fence are retried, and a moved fence has the next write read the column lists again.

The integration suite runs against Lite through a test harness that serves the Lite app
and a loopback ClickHouse HTTP endpoint over the same engine
([testing](../development/testing.md#against-loom-lite)).

## Process model

chDB lets one process open a data directory; a second one is refused by the engine
(`Cannot lock file`). Lite is therefore one local daemon per data directory, not a
library that each client loads. `loom lite` (`server/cli/lite.py`) supervises two
children. In the foreground each runs in its own process group so that the supervisor
can stop both when it receives Ctrl-C.

- It loads the settings first, so a refused setting stops it before anything starts.
- On Linux and macOS it makes the directory owner-only (`0700`). On Windows it checks
  the owner and the access list with pywin32. A directory shared with accounts beyond
  the current user, administrators and the system is refused. The supervisor holds
  `lite.lock` for its lifetime using `flock` on Unix and a byte-range lock on Windows.
  Only one start at a time runs on a directory. A start that finds it held waits, up to 10
  minutes, for that start to serve, then prints its URL; one that finds it free after
  the other start ended without serving goes on itself.
- Before it takes the lock, it writes the local-LLM preset into the directory's
  `loom.env` (`server/cli/local_llm_preset.py`). Running before the lock lets a start
  beside a running Lite, such as the user service, write the file; it then says to
  restart that Lite.
  - **The lines.** The preset holds the lines install.sh writes, which a unit test holds
    install.sh to, with `LOOM_LOCAL_LLM_BASE_URL=http://localhost:11434/v1` and no
    endpoint allowance, since loopback needs none.
  - **The option.** `--local-llm ollama` writes it over whatever LLM the file chooses.
    `--local-llm off`, or `LOOM_LOCAL_MODELS=off` without the option, writes nothing and
    never asks.
  - **The variable.** `LOOM_LOCAL_MODELS=ollama`, which
    `loom.lite.start(local_llm="ollama")` sets at each start it makes, writes it only on
    the first start of a new directory (no `metadata/`, which every start leaves) with
    no LLM chosen: no `LOOM_LLM_PROVIDER` in the environment (an empty one included), no
    non-empty `LOOM_LLM_PROVIDER`, `LOOM_LLM_MODEL`, `OPENAI_API_KEY` or
    `ANTHROPIC_API_KEY` in it or in `loom.env`, and no provider or model in the YAML file
    `LOOM_SETTINGS_FILE` names, which the note then names too. A key
    counts as the user's choice of its provider, also one only in `loom.env`, which the
    server does not choose its provider from ([models and
    keys](../getting-started/models-and-keys.md#on-loom-lite) says why and what to set).
    A directory Lite has served can hold an LLM saved in Models & keys, which its store
    keeps and a start does not read. Once written, the preset chooses one, so a repeated
    start keeps the file's edits and the model it names. When the variable writes
    nothing, the start says so, unless the local provider runs with the preset's lines:
    every preset key is set, whatever its value, in the environment, in the dotenv file
    Lite reads (`loom.env` unless `LOOM_ENV_FILE` names another) or in the YAML file
    `LOOM_SETTINGS_FILE` names. The preset written into the file sets them all, and so
    do the lines set in the environment where Lite says to set them when `LOOM_ENV_FILE`
    is empty. A bare `LOOM_LLM_PROVIDER=local`, in any of them, gets the note: that
    provider runs without the preset's other lines. The note names the option, or, with
    `LOOM_ENV_FILE` naming another file or empty, that setting.
  - **The question.** With neither the option nor the variable, that first start asks,
    on a terminal, while Ollama answers `http://localhost:11434/api/version`, Lite reads
    the directory's own `loom.env` (`LOOM_ENV_FILE` unset or naming that file) and
    Lite's settings load with the preset's lines in it (below). A decline, or the end of
    input, writes nothing. The user service and `loom.lite.start` have no terminal and
    are never asked. On Unix neither is a start outside the terminal's foreground
    process group, which a read would stop. An ephemeral start is never asked either:
    its answer would go with its directory, so every start would ask again. Nor is a
    start with `--stop-on-stdin-close`, whose standard input is its caller's stop
    request, even on a terminal.
  - **The environment's LLM.** A `LOOM_LLM_PROVIDER` or `LOOM_LLM_MODEL` the environment
    sets wins over `loom.env`, also when its name is spelled in another letter case: the
    server loads its settings before it copies `loom.env` into its environment. Lite
    resolves the two over the preset's lines as the server does. A model alone runs on
    the preset's `local` provider, so the option writes the preset and names the model's
    variable; a provider other than `local`, or an empty one, refuses. With the
    variable, the start names the variables to unset, then the option to start with,
    or, with `LOOM_ENV_FILE` naming another file or empty, that setting. The option
    refuses (exit 2) ahead of the `LOOM_ENV_FILE` refusal below, since the preset's
    lines in any file would lose to it.
  - **Another settings file.** Lite edits only the directory's own file. With
    `LOOM_ENV_FILE` naming another file, or empty, a write the option or the variable
    asks for refuses and prints the lines. The option refuses whatever that file or
    Lite's environment holds, so its refusal says to start without it once the lines are
    set.
  - **An ephemeral start** writes it into the directory it made, for that run alone
    ([an ephemeral start](#an-ephemeral-start)).
  - **The edit.** It sets each preset key's first line in place, drops a later line for
    it, appends the missing keys, and keeps every other line and its line ending. A
    symlinked `loom.env` is written where it points, owner-only. On Windows the data
    directory and the directory the file is written in must both pass the privacy check
    before the write reads the file, since a rewritten file takes the access list of its
    directory. The question checks the data directory alone, where its settings check
    copies the file's text.
  - **Settings that refuse it.** Lite loads its settings from the edited text, in a
    temporary file in the data directory, before it asks and before it writes. When they
    refuse, as under a required inference gateway that does not list the preset's model
    server, the question is not asked and the start goes on; with the option, or the
    variable where it would write, the start refuses (exit 2). Either way `loom.env`
    stays as it was, so a later start, `--local-llm off` included, still loads.
- A Loom serving the directory is the server `lite.json` names, when the process that
  answers `/v1/health` at its URL is that server (the body's `instance` is
  `hostname:pid`); it is reported, and nothing starts. A file that names any other
  process, or that cannot be read, is ignored. Any other Loom answering on the port is
  refused (exit 1, "pass `--port`"), so a start never reports a server that does not
  hold its directory.
- It gives the directory a root secret of its own, `loom.key` (`0600`), unless a setting
  names `LOOM_JWT_SECRET`. The server signs with it and seals the provider keys saved in
  the dashboard with it, so the keys stay with the data they decrypt. The key is written
  and synced under a temporary name, then linked into place, so it is never seen partial
  and never replaced; one shorter than 32 bytes stops the start, naming the backup
  ([backing up Lite](../operations/backup-and-recovery.md#loom-lite)).
- With a local embedder, it fetches the model before the server starts
  (`python -m server.embedding.local_models fetch`), so the first write does not wait
  on a download. A model already on disk is not fetched again.
- It starts [the extractor](#the-extractor), then `loom serve` on loopback with
  `LOOM_STORAGE=chdb`, and waits until its own server (by `instance`) answers
  `/v1/health/ready` with 200, the criterion a load balancer reads; every 10 s it says
  which required checks still fail. A server whose `status` is `degraded` but ready
  serves, and the banner lists its error problems with their fixes. With sign-in off it
  also says, for a local model server, whether it serves Ask AI's model, on the live
  `LOOM_LOCAL_LLM_BASE_URL` that `/v1/admin/settings.list` lists, and the model jobs'
  (`llm_provider` and `llm_model` from `/v1/health`). The jobs' line probes the API root
  that `GET /v1/admin/models` says the jobs call, for a setup saved in Models & keys or
  the environment's, and that live base URL only for an environment root the report
  leaves out because it carries a credential. Ask AI's base URL, model and provider are
  live settings, which Admin → Settings changes in the server and not in the start's
  settings, as Models & keys changes the jobs' model and root. So a line whose read gets
  no answer is left out: Ask AI's, and the jobs' on a credentialed environment root, when
  `/v1/admin/settings.list` does not answer (a 503 while a model change is in progress,
  which lets `/v1/admin/models` through); the jobs' when `/v1/admin/models` does not.
  With sign-in on the start holds no token to read either, so both lines are left out.
  Either way the banner names no server or model that Ask AI or the jobs may no longer
  use. `/v1/admin/settings.list` shows a credential as `***`: a value the server shows as
  it would show the start's own is probed with the start's credential, and a line whose
  masked root differs is left out, since the start does not know that credential.
  Another process holding the directory stops that start at the preflight: "another
  process has `<path>` open: Loom Lite is already running there".
- Once the server is ready it writes `lite.json` (`{"pid", "server_pid", "port", "url"}`,
  `0600`, replaced whole) for a second start and for `loom.lite.start` in the Python SDK,
  and removes it on the way out. An extractor that exits is started again, after 2 s,
  then 4 s, up to a minute. One that refused to start (exit 78, `EX_CONFIG`: run as root,
  a kernel without Landlock, a data directory that holds the Python it loads, a setting it
  refuses) would refuse again, so `loom lite` says once that documents are stored but not
  extracted and leaves it stopped.
- `--port 0` serves on a free loopback port. The supervisor picks it last, as it starts
  the server, and `lite.json` and the banner name it. A service takes a fixed port.
  - The server binds its port at the end of its start, after the migrations, so
    another process can take a picked port first. The server then exits, and the
    supervisor picks another port and starts the server again while the extractor
    runs on: three picks in all, then the start fails.
  - A server that exits while its picked port is still free failed for a reason of
    its own, and a named port is the caller's: neither is started again.
- `--ready-file FILE` is for a caller that does not know the data directory or the
  port. Once the server is ready the supervisor writes `lite.json`'s content and the
  directory (`path`) to FILE (`0600`, replaced whole). On the way out it removes FILE
  while FILE still names it. Each start takes a FILE of its own.
  - Once the start holds its directory, and before any child starts, it removes a FILE
    an earlier start left and checks that FILE's directory takes a file. From then on
    FILE names this start or none.
  - Until then a FILE that a killed start left still names that start. A caller removes
    it before the start, or names a path that does not exist.
  - A start that finds Lite already serving its directory leaves FILE alone.
- `--stop-on-stdin-close` ties a start in the foreground to the caller that holds a
  pipe to its standard input. Once the pipe is at its end, because the caller closed it
  or exited in any way, a kill included, the supervisor stops as on Ctrl-C.
  - It looks at the pipe wherever it waits: for another start on the directory, for
    the server to become ready, and while it serves.
  - It does not look during a model download, which finishes first, or while it stops
    its children, so a pipe that closes after another stop request does not cut the
    stop short.
  - What a caller writes to the pipe is read and dropped.
  - A caller that also held standard output takes it along: the stop notices then go
    nowhere, and the children are stopped all the same.
  - A start given no pipe stops when its standard input is at its end: at once on a
    null device or a closed descriptor, and on a Windows console; on a Unix terminal,
    at Ctrl-D.
- On Windows the server writes its process ID to `lite.pid`. A virtual environment
  can start an intermediary whose process ID differs from the one in the health response.
  Creating `lite.stop` in the data directory requests a clean stop without a console,
  including while the supervisor waits for the server to become ready.
  The supervisor closes a pipe to each child. Each handles the closure as Ctrl-C.
- On Unix the supervisor sends SIGTERM to both children. On all platforms it waits
  up to 30 seconds for both children to exit, then kills any that remain.
  - Once the supervisor starts its children, a Ctrl-C or a termination signal is
    recorded and interrupts nothing. The supervisor stops at its next look, within a
    quarter second while it serves.
  - So a child that was starting as the signal came is stopped with the other, and
    two signals at once make one stop.
  - Before it serves, between two looks the supervisor waits on its requests: up to
    three health requests as the server starts, and behind the banner, with sign-in
    off, two settings requests, one model-setup request and one to each local model
    server it names, two when Ask AI's and the jobs' differ. An ephemeral start with
    `--port` makes one health request to that port before its first look. A health
    request waits 2 seconds for the connection and for each read of the answer, one to a
    model server 3, and a settings or model-setup request 5, so a peer that keeps
    sending holds the supervisor for as long as it does. A model server named by a host
    name is looked up first, for as long as the system's resolver takes, and each of its
    addresses gets the 3 seconds.
  - A write of the supervisor's own output is one more wait. While its standard
    output is a pipe that is full and that nobody reads, the write does not return,
    and the stop begins when the pipe is read.
  - A signal that comes while the children stop leaves no child running: on Unix it
    kills them at once.
  - A Ctrl-C or a hangup the process started out ignoring (a script's background job,
    `nohup clickhouse-loom-lite`) stays ignored. A start through `npx` ignores
    neither: Node resets signal handling as it starts, so a hangup stops a Lite
    started as `nohup npx @clickhouse/loom-lite`.
  - `lite.json` is removed even when the stop is cut short. A Ctrl-C while it waits
    for another start on the directory, or at the local-LLM question, exits with 130.
- The workers run in the serving process (`LOOM_BACKGROUND_WORKERS=on`).
- The plugins, SDKs and MCP clients connect over HTTP and MCP as they do to a server. An
  application that embeds Loom does the same: `loom.lite.start(path)` returns the URL of
  the Lite serving `path` (by default `LOOM_CHDB_PATH` from the environment, else
  `~/.loom/lite`) once it is ready, by the same `lite.json`, `instance` and
  `/v1/health/ready` checks, and starts `clickhouse-loom-lite` when none is named there
  (else `uvx --python ">=3.12,<3.14"` at the SDK's version, or `@latest` for a candidate
  SDK), so Lite's pinned dependencies never share the application's environment. Its
  `local_llm` (`"ollama"` or `"off"`) is the started Lite's `LOOM_LOCAL_MODELS`, so
  `"ollama"` writes the preset only on the first start of a new directory with no LLM
  chosen.

The settings refuse what would open the directory from a second process:
`LOOM_WEB_WORKERS` above 1, and workers in a child process
(`LOOM_WORKERS_PROCESS=child` with `auto` workers in a deployment).

### An ephemeral start

`loom lite --ephemeral` is for a test, a CI job or an evaluation run that keeps
nothing. The supervisor makes a directory (`0700`) under the system's temporary
directory (`TMPDIR`), serves it on a free port unless `--port` names one, and removes it
when it stops. Each start has its own directory, lock, key and port, so any number run
side by side and none meets the Lite on `~/.loom/lite`.

- The supervisor removes the directory when it stops: on Ctrl-C, on a termination
  signal (during the model download and the server's start too), when the server exits
  and when the start fails.
  - An ephemeral start records a Ctrl-C or a termination signal from its first step,
    so one interrupts neither the making of the directory nor its removal, and a
    repeated stop request leaves no half of it.
  - Read-only entries go with it: a clone's pack files, a Go module cache.
- A Ctrl-C or a termination signal during the model download ends the download, which
  can leave its unfinished `.partial` file in the model directory. A supervisor that
  is killed removes nothing and stops no child.
- It sends no [adoption report](../features/observability/telemetry.md) unless the
  start is given the setting: `LOOM_ADOPTION_TELEMETRY_ENABLED` in the environment or
  in the file `LOOM_ENV_FILE` names, or `adoption_telemetry_enabled` in the settings
  file `LOOM_SETTINGS_FILE` names. Every new directory would count as one more
  installation.
- The start reads the environment, and a `loom.env` only once the local-LLM preset
  wrote one into its directory (next bullet). `LOOM_ENV_FILE` names another file to
  read. `LOOM_CHDB_PATH` is not read.
- The local-LLM preset applies to that run alone. `--local-llm ollama` writes it into
  the new directory, and so does `LOOM_LOCAL_MODELS=ollama` with no LLM chosen, since
  the directory is new at every start. The server reads it there, the banner names it
  as the settings file, and it goes with the directory. Nothing outside the directory
  is written: with `LOOM_ENV_FILE` set, the option, and the variable where it would
  write, stop the start with exit 2, as on any start. That refusal, and the variable's
  note, name "its temporary directory's loom.env" rather than its path, which is gone
  once the start exits. The start never asks. The ready file holds what it holds on any
  start; `/v1/health` names the LLM the server runs (`llm_provider`, `llm_model`).
- `--ephemeral` goes without `--path` and `--restore-cleanup`, so it removes only a
  directory it made, and a service is never ephemeral.
- The local embedding model stays where every Lite reads it
  (`LOOM_LOCAL_EMBEDDING_MODEL_DIR`, `~/.loom/models`), so only the first start on a
  machine downloads it. A run with a home directory of its own sets that variable to a
  directory that outlives the run, or downloads the model each time.
- The caller reads the URL from `--ready-file`, or from the banner.

`loom.lite.ephemeral()` in the Python SDK is the same start as a context manager. It
yields the URL once Lite serves. Lite runs with `--stop-on-stdin-close`, on a pipe the
application holds and in a session of its own:

- Leaving the block closes the pipe, and the block waits until Lite has stopped and
  removed its directory.
- An application that ends without leaving the block (a kill, a crash) closes the
  pipe too, so Lite stops then as well. What stays is the application's own temporary
  directory, which holds Lite's output.
- A process forked from the application closes its copy of the pipe, so a worker
  that outlives the application does not keep Lite running. A forked process that
  leaves the block stops nothing and removes nothing: Lite and its output stay the
  application's.
- A terminal's Ctrl-C reaches Lite as the block ends, so code in the block can use
  Lite until then.
- A Lite still running 60 s after the pipe closed (it downloads the model) is sent
  a termination signal, and is killed 60 s after that. On Windows the termination is
  a kill: the supervisor ends at once, its children stop as their pipes close, and
  the directory stays. So does the application's temporary directory while a child
  still holds Lite's output file open.
- A Lite that fails while the block runs is a `RuntimeWarning` as the block ends,
  with the end of Lite's output.
- `local_llm="ollama"` runs Lite with `--local-llm ollama`, so the preset applies to
  that Lite alone, over a provider key in the environment. `loom.lite.start` sets
  `LOOM_LOCAL_MODELS` instead, which keeps a kept directory's edits; a new directory
  has none to keep. While the environment sets `LOOM_ENV_FILE`, another provider or an
  empty one, or while Lite's settings refuse the preset (a required inference gateway
  that does not list its model server), Lite exits with 2, and `ephemeral()` raises
  `RuntimeError` with Lite's output.
- `uvx` runs the Lite of the SDK's release, and the newest published Lite for a
  candidate SDK. A Lite older than these flags, whether `uvx` ran it or
  `clickhouse-loom-lite` is installed, refuses `--ephemeral`, and
  `loom.lite.start(port=0)` on it ends at its timeout: that Lite serves a port it does
  not name. It stays up and holds the directory, so the next start there fails until
  its process is stopped.

```python
import pytest
from loom import lite


@pytest.fixture(scope="session")
def loom_url():
    with lite.ephemeral() as url:
        yield url
```

## User service

For a solo coding agent, use `clickhouse-loom-lite service install` to keep Lite
available across terminal sessions. It runs the same supervisor at login on Windows,
macOS and Linux with a systemd user manager. `loom lite service` accepts the same commands.
`npx @clickhouse/loom-lite service install` records the installed Python
command. To upgrade the service, run `npx @clickhouse/loom-lite@latest service install`
with the same path and port. All three entry points run in the foreground when
called without a subcommand.

`server/cli/lite_service.py` writes one service per user. Install records the absolute
command and data directory and the loopback port. It refuses root, a directory held by
a foreground supervisor and an occupied port. Stop that process first or pass
`--path DIR --port PORT` to `service install`. Repeating the same install leaves a
running supervisor in place. A changed definition replaces it. Settings and keys
belong in the directory's `loom.env`. Install copies no shell variables into the
definition.

- On Windows, `server/cli/_lite_windows.py` puts `ClickHouse Loom Lite.lnk`
  in the current user's Startup folder. The shortcut runs the installed
  environment's `pythonw.exe` with the same module that install and start use.
  The service reads its command from `~/.loom/service/windows.json` and writes
  to `logs/lite.log` under the data directory. A separate lock in
  `~/.loom/service` identifies the sign-in supervisor while it runs. A command
  lock serializes changes to the shortcut and configuration. It is released
  before the readiness check so stop can interrupt startup.
  Stop writes a request there so a foreground process ignores it. It also
  records the current sign-in so a queued shortcut cannot undo the stop.
  An explicit start or the next sign-in clears that record. Start or restart
  the service manually if the supervisor exits before sign-out.
- On macOS, launchd loads `~/Library/LaunchAgents/com.clickhouse.loom-lite.plist`
  in the user's graphical login session. It keeps the supervisor running and sends
  both output streams to `logs/lite.log` under the data directory. The children stay
  in the agent's process group so launchd can reap them if the supervisor dies.
  A stop unloads the agent so launchd cannot immediately restart it.
- On Linux, `systemctl --user` enables `loom-lite.service` for `default.target`.
  The unit lives in `~/.config/systemd/user/` under the default configuration root.
  It restarts on failure and logs to the user journal. `KillMode=mixed` sends
  SIGTERM to the supervisor so it can drain both children itself.

Install, start and restart wait for the supervisor PID from the service manager
to match `lite.json`, the server PID to match `/v1/health` and `/v1/health/ready`
to return 200. `service status` shows the manager state and server health.
`service logs` prints recent output and `--follow` keeps it open.
All three managers allow 35 seconds for the supervisor's 30-second shutdown.
A stop that begins more than 5 seconds late, behind requests the supervisor was
waiting on, and then waits a child's whole 30 seconds outlasts the 35, and the
manager ends it as it ends a supervisor that hangs.
On Windows, if the supervisor hangs, the command checks its process creation time
before ending it. The server and extractor drain when their pipes close.
The server holds its own lock in the service directory until it exits. The
command waits up to 30 more seconds for that lock. A retry checks it again.
`service stop` leaves the login entry in place. `service uninstall` removes it and
keeps the data directory, including `loom.env` and `loom.key`.

## Defaults

`LOOM_STORAGE=chdb` changes these defaults (`server.settings.LITE_DEFAULTS`). They sit
under every source: the environment, the data directory's `loom.env` (`server.cli.lite`
names it as `LOOM_ENV_FILE`, and `loom lite` reads no start-directory `.env`) and the
settings file each win over them, and the model settings saved in the dashboard and the
live settings changed under Admin → Settings win over all of those.

The local-LLM preset is not one of these defaults: it is lines Lite writes into
`loom.env` (above), so each value shows as the dotenv file's under Admin → Settings,
and the model it names stays the one the machine pulled when the default changes, until
`--local-llm ollama` writes the preset again.

| Setting                                       | Value                        | Why                                                                  |
| --------------------------------------------- | ---------------------------- | -------------------------------------------------------------------- |
| `LOOM_AUTH_REQUIRED`                          | `false`                      | one user, no sign-in; the server binds `127.0.0.1`                   |
| `LOOM_SELF_SIGNUP`                            | `open`                       | with sign-in on, people sign up in the dashboard                     |
| `LOOM_EMBEDDING_MODEL`                        | `local`                      | fastembed on the CPU, no API key                                     |
| `LOOM_LOCAL_EMBEDDING_MODEL_DIR`              | `~/.loom/models`             | one copy of a model for every directory                              |
| `LOOM_BACKGROUND_WORKERS`                     | `on`                         | the one process runs the workers                                     |
| `LOOM_SHUTDOWN_READY_DELAY_S`                 | `0`                          | no load balancer to drain                                            |
| `LOOM_ASSISTANT_ENABLED`                      | `true`                       | Ask AI, free on the machine's own model server                       |
| `LOOM_ASSISTANT_PROVIDER`                     | `local`                      | Ollama's address, the `LOOM_LOCAL_LLM_BASE_URL` default              |
| `LOOM_ASSISTANT_MODEL`                        | `qwen3:8b`                   | calls tools and cites on a laptop                                    |
| `LOOM_CODE_REPOS_ROOT`                        | `<data>/var/code_repos/self` | not wherever `loom lite` was started                                 |
| `LOOM_COPY_RULE_RUNS_BEHIND_INTERVAL_SECONDS` | `900`                        | requests share the one process: a copy rule backlog waits 15 minutes |
| `LOOM_CODE_SCIP_*_ENABLED`                    | `false`                      | Lite installs no SCIP producer: no compiler tier runs (below)        |

The six compiler-tier switches are `LOOM_CODE_SCIP_DELTA_ENABLED`,
`LOOM_CODE_SCIP_FULL_ENABLED`, `LOOM_CODE_SCIP_TS_DELTA_ENABLED`,
`LOOM_CODE_SCIP_PY_DELTA_ENABLED`, `LOOM_CODE_SCIP_GO_DELTA_ENABLED` and
`LOOM_CODE_SCIP_JVM_DELTA_ENABLED`. A producer
found on a host short of memory would re-run its whole job every pass (scip-python holds
about 15 GB). An install upgraded from a release that ran a tier stops running it, and
its compiler rows go stale as files change: set the tier's switch (for C++ both
`LOOM_CODE_SCIP_DELTA_ENABLED` and `LOOM_CODE_SCIP_FULL_ENABLED`) to `true` where its
indexer is installed and the host has the memory. With `LOOM_CODE_SCIP_APPLY_ENABLED` off,
`code.index_status` names the switch of each tier the tree calls for that is off. With it
on, SCIP uploaded through `code.scip_ingest` can feed a tier: one with a watermark gets no
note, and one without is noted as having no applied upload, with `code.scip_status` named
for a batch already sent.

The code plane's other working directories (`LOOM_CODE_SCIP_CHECKOUT_DIR`,
`LOOM_CODE_SCIP_LOCK_DIR`, `LOOM_CODE_SCIP_GO_MODCACHE`, `LOOM_CODE_SCIP_JVM_CACHE` as
`var/jvmcache`) move under `<data>/var/` too
(`server.settings.LITE_DIRECTORIES`). Auth off resolves to the single-user identity
provider, and auth on to trust-network, as on the standalone stack. The assistant's
provider and model are defaulted together: a setting that names
`LOOM_ASSISTANT_PROVIDER` keeps the catalog's model default. With auth off, an Ask AI
answer acts for the single user, under a token minted for that answer with the viewer
role on its namespace alone ([assistant](assistant.md#each-callers-own-identity)). The embedding width
follows the model (`local:bge-base` is 768), unless `LOOM_EMBEDDING_DIM` names one.
Authentication can be turned on, with the dashboard's sign-up, OIDC sign-in or SCIM
provisioning. What needs more than one machine cannot: with `LOOM_STORAGE=chdb` the
settings refuse `LOOM_STORAGE_AUTHORITY=postgres`, `LOOM_CELL` and `LOOM_REPLICA_COUNT`
above 1, naming the full server.

## The engine directory

`server.core.chdb.prepare` readies the directory before the engine opens it:

- **Keeper.** The engine runs a single-node Keeper of its own (`embedded_keeper=1`) with
  its log and snapshots under the directory, so the KeeperMap tables (leases, claims,
  the migration lock, sign-in state) keep their strict compare-and-set and survive a
  crash. The engine is always opened with it: KeeperMap tables cannot load without it.
- **System logs.** A configuration file (`loom-lite.xml`) turns on `system.query_log`
  and `system.part_log`, kept 30 days as on a server
  (`deploy/clickhouse-config/system_logs.xml`). chDB keeps its `system` database in
  memory unless `metadata/system.sql` exists, so a fresh directory gets that file with
  an `Atomic` engine, and the logs persist across restarts like a server's. It also
  admits the `loom_` custom settings that carry [statement ids](#one-code-path).
- **Background pools.** The same file sets `background_pool_size` and
  `background_schedule_pool_size` to 16; chDB alone runs 2 of each. The first sizes the
  merge pool, which rewrites every part of each table an erasure's mutations change; a
  ClickHouse server runs 16 from 4 GiB of memory up. The second runs periodic tasks,
  among them each table's task that hands its next merge or mutation to the merge pool.
  One mutation over 52 parts took 7-9 s with both pools at 2 and under 1 s at 16. More
  merge threads hold more parts in memory at once, so Lite needs a machine with at least
  4 GiB, as any deployment's ClickHouse does
  ([ClickHouse requirements](../operations/deployment.md#clickhouse-requirements)).
  `prepare` rewrites a `loom-lite.xml` that differs, so a directory made by an earlier
  release takes the pools at its next start.
- **Temporary files.** clickhouse-connect's chDB client writes each insert to a
  temporary file that the engine reads (`INSERT ... FROM INFILE`). They go in `tmp`
  under the directory (`0700`), which is the process's temporary directory, so what a
  crash leaves there stays with the data it belongs to. The first connection of a
  process empties it: the engine then holds the directory, so no other process writes
  there.

The preflight refuses an engine without the stemming and Unicode case functions the
schema uses (`stem`, `lowerUTF8`), without its Keeper, or with a zero `serverUUID()`,
which the session-protection proof refuses as it does on a server. It names the
chdb-core release to install (`server.core.chdb.MIN_CHDB_CORE`).

## The extractor

The server parses no original in its own process, on Lite as on a server. `loom lite`
starts the reference extractor (`python -m loom_extractor`, in the server wheel) on a
free loopback port with a token made for that start, and points the server at it, unless
a setting names a document extractor (`LOOM_DOCUMENT_EXTRACTOR_URL`, or a document
format's route in `LOOM_DOCUMENT_EXTRACTORS_JSON`; a route for `audio` or `video` names
a transcriber, which leaves the reference extractor in place). The server gets the
start's token under the extractor's URL in `LOOM_DOCUMENT_EXTRACTOR_TOKENS_JSON`, beside
the operator's entries, and `LOOM_DOCUMENT_EXTRACTOR_TOKEN` stays as the operator set
it, so a transcriber's route keeps its token and no other service receives the start's
token. The extractor's environment holds its own `LOOM_EXTRACTOR_*` settings, from
`loom.env` and the shell's over them, and nothing else, so a parser a hostile file takes
over finds no provider key in it. Its log is `<data>/extractor.log`.

The extractor runs as the user, with no container around it, so `loom lite` names the
data directory in `LOOM_EXTRACTOR_PRIVATE_DIR`. Each extraction runs in a confined
child: on Linux seccomp, no-new-privileges, a non-dumpable process and a Landlock
ruleset under which it reads only what Python loads it from and the system's own
directories, so neither the home directory nor the data directory with `loom.key`; the
extractor refuses to start on a kernel without Landlock, or when the data directory
holds a directory Python loads it from or, on Linux, sits inside one, since a child
could not load its parsers. On macOS a Seatbelt profile refuses the network, new
processes, file writes, reads of the home directory and reads of the data directory
wherever it is. On Windows each parser runs in an AppContainer with no capabilities.
A job limits its memory, CPU time and process count. The extractor checks that a parser
cannot list the Lite directory before it accepts a document
([document extraction](document-extraction.md#the-service-boundary)).

OCR
loads Tesseract and Leptonica from the system: Debian's `libtesseract5` and
`tesseract-ocr-eng`, or Homebrew's `tesseract` on a Mac. Without them a scanned page or
a large picture is reported not complete, as on an image built without OCR, and
`extractor.log` says so once.

## Repositories

A repository is added from the dashboard or with `code.repo.add` as on a server, and
every repository job (the clone, each fetch and, with a compiler tier turned on, its
build) runs in the repository-job sandbox: bubblewrap on Linux, a Seatbelt profile on
macOS, which needs nothing installed. What the macOS profile does not give that
bubblewrap does (a memory limit, a per-job process count, ending a process that left
the job's process group, ssh remotes) is listed under
[repository-job sandbox](../operations/code-index-operations.md#repository-job-sandbox).
A Linux host without bubblewrap refuses the add, as a server does, and still indexes
the repositories `LOOM_CODE_REPOS_JSON` lists. Native Windows lacks the repository
sandbox and the resource limits for bounded code parsing. Use WSL 2 for repository jobs,
bounded code parsing and instance transfers.

## Packaging

Two wheels, both pure Python:

- **`clickhouse-loom-server`**: the `server` package, the reference extractor beside it,
  and the files the server reads at runtime in the checkout's layout under
  `server/_shipped/` (the migrations, `schema.sql`, the built dashboard, the docs
  `help.search` reads, the agent guide, the code calibration probes;
  `server.core.paths.SHIPPED_ROOT`). The build hook (`hatch_build.py`) adds them; a
  release build sets `LOOM_WHEEL_SHIPPED=require`, under which a missing one fails it.
- **`clickhouse-loom-lite`**: metadata alone. It requires the server with its
  `extractor`, `local-embedder`, `code` and `aws` extras, and `chdb-core` at the release
  Lite was tested with, and pins every package beneath the server's extras to the
  version `uv.lock` holds (`lite/hatch_build.py`). The `lemma` extra's pins (lemmagen3)
  carry a marker for macOS and Linux x86_64, the platforms it has wheels for; on Linux
  arm64 and Windows the lemma column holds plain lowercase tokens. Stemming works
  on all four platforms. Windows pins `tzdata` for the extractor so Parquet timestamps
  keep their time zone offsets. Other dependencies that only chdb-core needs, such as
  pandas, resolve at install because chdb-core is outside `uv.lock`. Its command,
  `clickhouse-loom-lite`, is `loom lite`, and it puts no other `loom` command on PATH.
  It is installed as an application (uvx, pipx), which is what makes exact pins safe.

Every pinned package has a wheel for macOS 14 or later on Apple silicon and for Linux on
x86_64 and arm64 with glibc 2.28 or later. On Windows x86_64 Lite uses Python 3.12.4 or
later in the 3.12 or 3.13 series for private directory creation. Intel
macOS is not among them: `cryptography` and `onnxruntime` publish macOS wheels for Apple
silicon only. Nor is musl (Alpine), for which `chdb-core` has none, or an older glibc,
below `pyarrow`'s. The `lite` workflow first checks that the chdb-core release Lite pins
is on PyPI (`scripts/gates/lite_engine.py`), since no install resolves before it is:
until then it warns, the smoke does not run, and a release publishes no Lite and does
not hold the Python SDK for it; a manual run, for the integration suite on Lite, fails,
and so does a release's check when PyPI does not answer, which turns the run red and, on
a final, holds the Python SDK until its failed jobs are re-run.
It builds both wheels, checks what the server wheel carries, scans the pinned set for a
critical CVE with a fix, installs binaries only on each platform with Python 3.12 and
3.13, and runs `scripts/gates/lite_smoke.py`. It also packs the npx launcher and
checks that it can invoke the Lite command from the built wheels on each platform.
The release workflow calls it at the tag (`lite`). On a final release, `pypi-lite`
publishes both wheels before `npm-lite` publishes the tested tarball.
The Lite workflow runs on a pull request that
touches anything the server wheel ships or the Python SDK the smoke drives, on every
cell when Lite's own files change and on one cell (Linux x86_64, Python 3.12) otherwise,
and on every cell on main and nightly. In the release workflow the preflight reports the
same engine check as a warning, and once that chdb-core release is on PyPI the job that
publishes a final's Python SDK waits until `pypi-lite` published that Lite, so no tag
then publishes an SDK whose `uvx` fallback names a Lite that is not on PyPI, while the
images and the other packages do not wait on it. A candidate publishes no Lite, so an
SDK at a candidate version runs the newest (`@latest`, `loom.lite.command`) and does not
wait on it.

## The one user

Lite starts with auth off on a loopback address, so it is a single-user server only this
machine reaches: a call without a token acts as the one user, subject `you`, as
[the one user](security.md#the-one-user) describes. The dashboard, the CLI and the SDKs
on this machine decide as `human:you`; an agent over MCP acts as `process:you` and
cannot approve what agents wrote.

## What Lite does not have

- **SQL access** (`insights.query`) runs each statement as a separate analyst ClickHouse
  user, under its grants and row policies. chDB runs every statement as its one user: it
  ignores a login and refuses `EXECUTE AS`. So Lite creates no analyst user, the op
  answers `ANALYSIS_UNAVAILABLE`, and Ask AI is not given the SQL tool. The chDB client
  refuses any statement sent with a login (`server.core.chdb`), and the settings refuse
  `LOOM_CH_READER_USER`, rather than run either with the engine's rights.
- **A platform admin.** With auth off no caller is one, so `erasure.request` refuses a
  scope that names only mirrors or code stores, `erasure.status` and `erasure.list` leave
  out a saga that names only those, and the admin event views (`events.tail`, consumers,
  fleet cost) read the masked event source, which leaves out mirror-marked fields and
  code-store namespaces. A code store is erased with its repository by `code.repo.remove`.
- **ClickStack telemetry.** The OTel exporters write through the embedded engine, find
  no `otel_*` tables and turn themselves off after one log line. An OTLP endpoint
  (`LOOM_OTEL_EXPORTER_OTLP_ENDPOINT`) still receives spans and metrics.

## Telemetry

Adoption reports from Lite carry `clickhouse_hosting = chdb`, and `clickhouse_version`
is the version of the engine chDB embeds ([telemetry](../features/observability/telemetry.md)).
