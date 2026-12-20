"""`loom code <sub>`: one root span per invocation, stderr logging, stdout untouched.

The span makes scheduled scip-full/scip-delta/backfill runs observable without
tailing a log file. `init_otel` is suppressed under pytest by design, so these
tests route the CLI tracer to a private in-memory provider and check the span
shape, the exit-code/status stamping, and that stdout (which run logs and
operators grep) is unchanged byte for byte.
"""

from __future__ import annotations

import logging
import sys
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from server.cli import code, code_run, code_scip

pytestmark = pytest.mark.usefixtures("stub_model_command")


@pytest.fixture(autouse=True)
def offline_provider_connection(monkeypatch):
    """Telemetry tests do not connect to provider configuration or a real DB."""
    ch = SimpleNamespace(connected=False, connect=AsyncMock(), disconnect=AsyncMock())
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)
    monkeypatch.setattr("server.code.app.index.repo_registry.refresh_db_repos", AsyncMock())


@pytest.fixture
def cli_spans(monkeypatch: pytest.MonkeyPatch) -> Any:
    from opentelemetry import trace as _trace
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    real = _trace.get_tracer

    def _get_tracer(name: str, *a: Any, **kw: Any) -> Any:
        return provider.get_tracer(name) if name == "loom.cli" else real(name, *a, **kw)

    monkeypatch.setattr(_trace, "get_tracer", _get_tracer)
    # `init_otel` is a no-op under pytest (returns None); `shutdown` must be
    # harmless with nothing initialized.
    return exporter


@pytest.fixture(autouse=True)
def fresh_cli_logging(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """`_setup_cli_logging` runs once per process, binds its handler to the
    `sys.stderr` of that moment and lowers the root and noisy-library levels.
    Every `_run` here trips it, so each test re-arms the latch, starts from
    an empty root handler list and gets the levels back afterwards."""
    monkeypatch.setattr(code_run, "_LOGGING_CONFIGURED", False)
    monkeypatch.setattr(logging.getLogger(), "handlers", [])
    names = ("", "httpx", "httpcore", "clickhouse_connect", "urllib3")
    levels = {n: logging.getLogger(n).level for n in names}
    yield
    for n, level in levels.items():
        logging.getLogger(n).setLevel(level)


def test_run_wraps_subcommand_in_a_root_span(
    cli_spans: Any, capsys: Any, fresh_cli_logging: None
) -> None:
    async def _sub() -> int:
        print("backfill: 3 files at abcdef123456")  # the stdout contract
        code_run._note(files=3, symbols=10, edges=4, errors=0, head="abcdef123456")
        return 0

    assert code_run._run("backfill", _sub()) == 0

    out, err = capsys.readouterr()
    assert out == "backfill: 3 files at abcdef123456\n"  # nothing added to stdout
    assert "cli.code.backfill: start" in err and "exit 0" in err  # logging on stderr

    (span,) = cli_spans.get_finished_spans()
    assert span.name == "cli.code.backfill" and span.parent is None
    a = dict(span.attributes or {})
    assert a["loom.operation"] == "cli.code.backfill"
    assert a["loom.cli.status"] == "ok" and a["loom.cli.exit_code"] == 0
    assert a["loom.cli.files"] == 3 and a["loom.cli.symbols"] == 10 and a["loom.cli.edges"] == 4
    assert a["loom.cli.head"] == "abcdef123456"
    assert isinstance(a["loom.cli.duration_ms"], int)


def test_nonzero_exit_marks_span_error(cli_spans: Any) -> None:
    from opentelemetry.trace import StatusCode

    async def _sub() -> int:
        return 2

    assert code_run._run("scip-full", _sub()) == 2
    (span,) = cli_spans.get_finished_spans()
    a = dict(span.attributes or {})
    assert a["loom.cli.status"] == "error" and a["loom.cli.exit_code"] == 2
    assert span.status.status_code == StatusCode.ERROR


def test_exception_is_stamped_and_re_raised(cli_spans: Any) -> None:
    async def _sub() -> int:
        raise RuntimeError("harness exit 3")

    with pytest.raises(RuntimeError):
        code_run._run("scip-delta", _sub())
    (span,) = cli_spans.get_finished_spans()
    a = dict(span.attributes or {})
    assert a["loom.cli.error"].startswith("RuntimeError: harness exit 3")
    assert a["loom.cli.exit_code"] == 1


def test_a_failed_shutdown_is_one_line_with_no_traceback(cli_spans: Any, capsys: Any) -> None:
    import argparse

    from server.cli.dispatch import _dispatch
    from server.core.retirement import UNFINISHED

    async def _sub() -> int:
        error = TimeoutError()
        error.add_note(UNFINISHED)
        raise error

    args = argparse.Namespace(cmd="code", func=lambda _: code_run._run("backfill", _sub()))
    assert _dispatch(args) == 1
    err = capsys.readouterr().err
    assert "cli.code.backfill: start" in err  # this run's logging is captured
    assert "Traceback" not in err and "cli.code.backfill: failed" not in err
    assert err.count("✗ the command returned, but its shutdown did not complete") == 1
    (span,) = cli_spans.get_finished_spans()
    assert dict(span.attributes or {})["loom.cli.exit_code"] == 1


def test_loom_code_backfill_without_the_embedders_key_is_one_line_with_no_traceback(
    cli_spans: Any, capsys: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`loom code backfill --phase embed` without the embedder's key exits 2 with the
    refusal on one line, as `loom reembed` does, and its log line and span record exit 2.
    Fails while `_run` logs the refusal's traceback before `_dispatch` prints it, or
    records exit 1."""
    import argparse

    from server.cli.dispatch import _dispatch
    from server.embedding import embedder
    from server.settings import settings

    monkeypatch.setattr(settings, "embedding_provider", "")
    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.setattr(embedder.gateway, "keyless", lambda: False)
    embedder.reset()
    parser = argparse.ArgumentParser()
    code.register_code_cli(parser.add_subparsers(dest="cmd"))
    args = parser.parse_args(
        ["code", "backfill", "--phase", "embed", "--org", "acme", "--namespace", "repo"]
    )

    assert _dispatch(args) == 2
    err = capsys.readouterr().err
    assert "cli.code.backfill: start" in err  # this run's logging is captured
    assert "Traceback" not in err and "cli.code.backfill: failed" not in err
    (line,) = [ln for ln in err.splitlines() if "✗" in ln]
    assert line.strip().startswith(
        "✗ LOOM_EMBEDDING_MODEL=text-embedding-3-large needs OPENAI_API_KEY, which is not set."
    )
    assert "cli.code.backfill: exit 2 after" in err
    (span,) = cli_spans.get_finished_spans()
    assert dict(span.attributes or {})["loom.cli.exit_code"] == 2


def test_a_loom_code_command_refused_for_another_deployment_is_one_line(
    cli_spans: Any, capsys: Any
) -> None:
    """A `loom code` command refused for another deployment prints the refusal on one
    line and exits 2, as any `loom` command does, with exit 2 in its log line and span.
    Fails while `_run` logs the refusal's traceback, or records exit 1."""
    import argparse

    from server.cli.dispatch import _dispatch
    from server.core.pg import AuthorityMismatch

    async def _sub() -> int:
        raise AuthorityMismatch("this deployment's memory authority is postgres")

    args = argparse.Namespace(cmd="code", func=lambda _: code_run._run("backfill", _sub()))
    assert _dispatch(args) == 2
    err = capsys.readouterr().err
    assert "cli.code.backfill: start" in err  # this run's logging is captured
    assert "Traceback" not in err and "cli.code.backfill: failed" not in err
    assert err.count("✗ this deployment's memory authority is postgres") == 1
    assert "cli.code.backfill: exit 2 after" in err
    (span,) = cli_spans.get_finished_spans()
    assert dict(span.attributes or {})["loom.cli.exit_code"] == 2


def test_cli_logging_goes_to_stderr_once(fresh_cli_logging: None) -> None:
    code_run._setup_cli_logging()
    code_run._setup_cli_logging()
    root = logging.getLogger()
    stderr_handlers = [
        h
        for h in root.handlers
        if isinstance(h, logging.StreamHandler) and getattr(h, "stream", None) is sys.stderr
    ]
    assert len(stderr_handlers) == 1
    assert root.level <= logging.INFO


def test_every_code_subcommand_is_named_for_its_span() -> None:
    """Each `_cmd_*` must go through `_run("<sub>", ...)` — a subcommand added
    with a bare `asyncio.run` would silently lose its span and logging."""
    import inspect
    import re

    src = inspect.getsource(code)
    cmds = re.findall(r"def (_cmd_\w+)\(", src)
    assert len(cmds) >= 13
    for cmd in cmds:
        body = src.split(f"def {cmd}(", 1)[1].split("\ndef ", 1)[0]
        assert re.search(r'_run\("[a-z-]+", _\w+\(args\)\)', body), cmd


@pytest.mark.asyncio
async def test_scip_delta_subcommand_prints_result_line(
    monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    """A shell snippet printed `RESULT: <result>`; the subcommand
    that replaces it must keep that line and turn errors into exit 1."""
    from server.code.workers import scip_delta as w
    from server.core import ch

    class _Client:
        connected = False

        async def connect(self) -> None: ...
        async def disconnect(self) -> None: ...

    monkeypatch.setattr(ch, "get_client", lambda: _Client())

    async def _pass() -> w.CodeScipDeltaResult:
        return w.CodeScipDeltaResult(repos_checked=1, deltas_applied=1)

    monkeypatch.setattr(w, "run_pass", _pass)
    import argparse

    assert await code_scip._scip_delta(argparse.Namespace()) == 0
    out, _ = capsys.readouterr()
    assert out.startswith("RESULT: CodeScipDeltaResult(repos_checked=1, deltas_applied=1")

    async def _bad() -> w.CodeScipDeltaResult:
        return w.CodeScipDeltaResult(repos_checked=1, errors=["ns: RuntimeError: boom"])

    monkeypatch.setattr(w, "run_pass", _bad)
    assert await code_scip._scip_delta(argparse.Namespace()) == 1
    out, err = capsys.readouterr()
    assert out.startswith("RESULT: ") and "boom" in err
