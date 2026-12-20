# Loom Lite

Run [ClickHouse Loom](https://github.com/ClickHouse/loom) for one user on this
machine. Lite stores agent memory, documents and a code index in an embedded
ClickHouse engine. You can start it without Docker or an API key.

> **This is not an officially supported ClickHouse product.** [Details](https://github.com/ClickHouse/loom/blob/main/README.md#support)

## Run in a terminal

```bash
npx @clickhouse/loom-lite --open
```

Use Node.js 22.15 or later in the 22 series, or 23.11 or later, and the system
`tar`. The first run downloads a checksum-verified copy of uv, which installs
Python 3.13 and the matching `clickhouse-loom-lite` package under
`~/.loom/runtimes`. That package installs the embedded engine (`chdb-core`)
automatically. Later runs reuse that installation.

The dashboard opens at `http://127.0.0.1:7777`. Connect your agent to
`http://127.0.0.1:7777/mcp`. Use `--path DIR` to choose a data directory
instead of `~/.loom/lite` and `--port PORT` to choose another port.
Press Ctrl+C to stop Lite. For a test or a CI job, `--ephemeral` serves a new
temporary directory on a free port and removes it when Lite stops.

To run Loom's model jobs on the Ollama of this machine, with no API key, start it
once with `npx @clickhouse/loom-lite --local-llm ollama`.

## Start at login

On Windows, macOS or Linux with a systemd user manager, stop the foreground
process first. Run these commands as your own user. On Windows, install
starts Lite immediately and adds a shortcut to your Startup folder.

```bash
npx @clickhouse/loom-lite service install
npx @clickhouse/loom-lite service status
npx @clickhouse/loom-lite service logs --follow
```

The service uses the installed runtime even if you clear the npm cache. To
upgrade, run `npx @clickhouse/loom-lite@latest service install` with the same
path and port. Run `npx @clickhouse/loom-lite service uninstall` to remove the
login entry and keep your data and settings.

Lite runs on Apple silicon, Linux x86_64 or arm64 with glibc, and Windows x86_64.
See the
[Loom Lite guide](https://github.com/ClickHouse/loom/blob/main/lite/README.md)
for platform requirements, models and keys.
