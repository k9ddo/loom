"""The local-LLM preset (`server.cli.local_llm_preset`) and `loom lite` writing it into its
data directory's loom.env: on `--local-llm ollama`; on the first start of a new directory
with no LLM chosen, on `LOOM_LOCAL_MODELS=ollama`, or when that start, on a terminal,
finds Ollama and the person says yes. install.sh is held to the same preset in
tests/unit/test_install_script.py."""

from __future__ import annotations

import base64
import builtins
import contextlib
import io
import json
import os
import re
import subprocess
import sys
import threading
import urllib.error
import urllib.request
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest
from dotenv import dotenv_values
from loom import lite as sdk_lite

from server.cli import app, lite, local_llm_preset
from server.core.hosts import is_loopback_host
from server.core.llm_provider import DEFAULT_MODEL_BY_PROVIDER, KEY_ENV_BY_PROVIDER
from server.core.paths import REPO_ROOT
from server.settings import Settings
from server.settings.catalog import url_host
from tests.unit.test_lite_launcher import _EPHEMERAL, _PIPED, _UP, _ephemeral, _lite, _stdin

LITE_PRESET = local_llm_preset.lite_preset()
MODEL = DEFAULT_MODEL_BY_PROVIDER["local"]
# The address Lite's server serves on, which the banner asks.
LITE_URL = "http://127.0.0.1:7781"
# Windows upper-cases environment names, so a lower-case spelling exists only on POSIX.
_POSIX_CASE = pytest.mark.skipif(sys.platform == "win32", reason="names keep their case")


@pytest.fixture
def data(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """A new data directory whose loom.env Lite reads, in a shell that sets no LLM."""
    for name in ("LOOM_ENV_FILE", "LOOM_LLM_PROVIDER", "LOOM_LLM_MODEL", "LOOM_LOCAL_MODELS"):
        monkeypatch.delenv(name, raising=False)
    for name in KEY_ENV_BY_PROVIDER.values():
        monkeypatch.delenv(name, raising=False)
    for name in LITE_PRESET:
        monkeypatch.delenv(name, raising=False)
    return tmp_path / "lite"


def _on_terminal(monkeypatch: pytest.MonkeyPatch, answer: str | type[BaseException]) -> list[str]:
    """A terminal whose person types `answer` (or raises it) at each question; the
    questions asked."""
    asked: list[str] = []

    def typed(prompt: str = "") -> str:
        asked.append(prompt)
        if isinstance(answer, str):
            return answer
        raise answer

    monkeypatch.setattr(lite, "_on_terminal", lambda: True)
    monkeypatch.setattr(builtins, "input", typed)
    return asked


def _settings_file(data: Path) -> dict[str, str | None]:
    return dotenv_values(data / lite.SETTINGS_FILE)


def test_the_preset_names_settings_and_follows_the_default_local_model(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fields = {f"LOOM_{name.upper()}" for name in Settings.model_fields}
    assert set(LITE_PRESET) <= fields
    assert LITE_PRESET["LOOM_LLM_MODEL"] == MODEL
    monkeypatch.setitem(DEFAULT_MODEL_BY_PROVIDER, "local", "another:1b")
    assert local_llm_preset.preset("http://h/v1")["LOOM_LLM_MODEL"] == "another:1b"
    assert local_llm_preset.lite_preset()["LOOM_LLM_MODEL"] == "another:1b"


def test_the_saved_configuration_note_names_each_preset_key_an_override_can_hold() -> None:
    """An Admin → Settings override of a LIVE key is kept in the deployment's store and
    beats the settings file, so the note said over a served directory names each one."""
    from server.settings._live import is_live

    live = {
        key
        for key in LITE_PRESET
        if is_live(Settings.model_fields[key.removeprefix("LOOM_").lower()])
    }
    assert live and set(re.findall(r"LOOM_[A-Z_]+", local_llm_preset.SAVED_WINS)) == live


def test_lite_loads_the_preset_from_its_settings_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    for name in LITE_PRESET:
        monkeypatch.delenv(name, raising=False)
    env_file = tmp_path / "loom.env"
    env_file.write_text("".join(f"{k}={v}\n" for k, v in LITE_PRESET.items()))
    loaded = Settings(_env_file=str(env_file), storage="chdb")  # type: ignore[call-arg]
    assert (loaded.llm_provider, loaded.llm_model) == ("local", MODEL)
    assert loaded.memory_extract_verify_models == ""
    assert loaded.memory_conflict_resolver_enabled is False
    assert loaded.entity_extract_enabled is False
    assert loaded.llm_request_timeout_s == 1800
    assert loaded.extraction_queue_max_pass_seconds > (
        loaded.llm_retry_total_s + loaded.llm_request_timeout_s
    )
    # Ask AI keeps Lite's own model.
    assert (loaded.assistant_provider, loaded.assistant_model) == ("local", "qwen3:8b")
    # Loopback may receive restricted content, so Lite needs no allowance.
    assert is_loopback_host(url_host(loaded.local_llm_base_url))
    assert "LOOM_MODEL_ENDPOINT_INSECURE_ALLOWED" not in LITE_PRESET


def test_the_preset_replaces_its_own_lines_and_keeps_every_other(tmp_path: Path) -> None:
    text = (
        "# my settings\r\n"
        "OPENAI_API_KEY=sk-mine\r\n"
        "\r\n"
        "export LOOM_LLM_PROVIDER=openai # hosted\r\n"
        "  LOOM_LLM_MODEL=gpt-6-luna\r\n"
        "LOOM_ENTITY_EXTRACT_ENABLED=false\r\n"
        "\r\n"
        "  LOOM_LLM_MODEL='a later one'\r\n"
        "LOOM_SOMETHING_ELSE=1"
    )
    values = {
        "LOOM_LLM_PROVIDER": "local",
        "LOOM_LLM_MODEL": MODEL,
        "LOOM_ENTITY_EXTRACT_ENABLED": "false",
        "LOOM_RETRIEVAL_JUDGE_MODEL": "",
    }
    out, changed = local_llm_preset.updated(text, values)
    assert out == (
        "# my settings\r\n"
        "OPENAI_API_KEY=sk-mine\r\n"
        "\r\n"
        "LOOM_LLM_PROVIDER=local\r\n"
        f"  LOOM_LLM_MODEL={MODEL}\r\n"
        "LOOM_ENTITY_EXTRACT_ENABLED=false\r\n"
        # The blank line above the dropped binding is a line of its own.
        "\r\n"
        "LOOM_SOMETHING_ELSE=1\r\n"
        # A file that holds preset keys gets no header above the missing ones.
        "LOOM_RETRIEVAL_JUDGE_MODEL=\r\n"
    )
    assert changed == ["LOOM_LLM_PROVIDER", "LOOM_LLM_MODEL"]
    assert local_llm_preset.updated(out, values) == (out, [])
    # The settings read a key in any letter case, the later spelling winning: a later
    # binding in another case is dropped too, and one that holds the value is kept.
    mixed = "LOOM_LLM_PROVIDER=openai\nloom_llm_provider=anthropic\nloom_llm_model=" + MODEL
    out, changed = local_llm_preset.updated(mixed, values)
    assert out == (
        "LOOM_LLM_PROVIDER=local\n"
        f"loom_llm_model={MODEL}\n"
        "LOOM_ENTITY_EXTRACT_ENABLED=false\n"
        "LOOM_RETRIEVAL_JUDGE_MODEL=\n"
    )
    assert changed == ["LOOM_LLM_PROVIDER"]
    with_mixed = tmp_path / "mixed.env"
    with_mixed.write_text(out)
    loaded = Settings(_env_file=str(with_mixed), storage="chdb")  # type: ignore[call-arg]
    assert (loaded.llm_provider, loaded.llm_model) == ("local", MODEL)
    # A dropped last line without an ending leaves no blank line above the appended keys.
    out, _ = local_llm_preset.updated("LOOM_LLM_MODEL=a\nLOOM_LLM_MODEL=b", values)
    assert out == (
        f"LOOM_LLM_MODEL={MODEL}\n"
        "LOOM_LLM_PROVIDER=local\n"
        "LOOM_ENTITY_EXTRACT_ENABLED=false\n"
        "LOOM_RETRIEVAL_JUDGE_MODEL=\n"
    )


def test_a_byte_order_mark_stays_and_a_file_holding_the_preset_is_not_rewritten(
    monkeypatch: pytest.MonkeyPatch, data: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """dotenv's reader drops a leading mark, which an editor on Windows can save."""
    data.mkdir()
    target = data / lite.SETTINGS_FILE
    target.write_bytes("\ufeff# mine\nLOOM_LLM_PROVIDER=openai\n".encode())
    _lite(monkeypatch, data, health=[None, _UP], local_llm="ollama")
    raw = target.read_bytes()
    assert raw.startswith("\ufeff# mine\nLOOM_LLM_PROVIDER=local\n".encode())
    assert _settings_file(data) == LITE_PRESET
    assert "replacing LOOM_LLM_PROVIDER" in capsys.readouterr().out
    # Run again, it changes nothing and says nothing of it.
    _lite(monkeypatch, data, health=[None, _UP], local_llm="ollama", models={MODEL})
    assert target.read_bytes() == raw
    assert local_llm_preset.CHOSEN.format(model=MODEL) not in capsys.readouterr().out
    text = raw.decode()
    assert local_llm_preset.updated(text, LITE_PRESET) == (text, [])


def test_a_byte_order_mark_is_not_doubled_by_a_dotenv_that_keeps_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The server wheel allows a dotenv older than the one Lite pins, whose reader parses
    the mark as part of the first key."""
    import dotenv.parser

    def keeps_the_mark(self: Any, stream: Any) -> None:
        self.string = stream.read()
        self.position = dotenv.parser.Position.start()
        self.mark = dotenv.parser.Position.start()

    monkeypatch.setattr(dotenv.parser.Reader, "__init__", keeps_the_mark)
    text = "\ufeffLOOM_LLM_PROVIDER=openai\n"
    once, changed = local_llm_preset.updated(text, {"LOOM_LLM_PROVIDER": "local"})
    assert (once, changed) == ("\ufeffLOOM_LLM_PROVIDER=local\n", ["LOOM_LLM_PROVIDER"])
    assert local_llm_preset.updated(once, {"LOOM_LLM_PROVIDER": "local"}) == (once, [])


def test_a_file_without_the_preset_gets_it_under_one_header() -> None:
    out, changed = local_llm_preset.updated("OPENAI_API_KEY=sk-mine\n", LITE_PRESET)
    lines = out.splitlines()
    assert lines[:2] == ["OPENAI_API_KEY=sk-mine", local_llm_preset.HEADER]
    # It names the option, which every launcher of Lite takes, and no `loom` command.
    assert "--local-llm ollama" in lines[1] and "loom lite" not in lines[1]
    assert lines[2:] == [f"{k}={v}" for k, v in LITE_PRESET.items()]
    assert changed == []
    assert local_llm_preset.updated("", LITE_PRESET)[0] == "\n".join(lines[1:]) + "\n"


class _ModelServer(BaseHTTPRequestHandler):
    """Ollama's two answers the probes read."""

    models = [MODEL]

    def do_GET(self) -> None:
        if self.path == "/api/version":
            body: dict[str, Any] = {"version": "0.13.0"}
        elif self.path == "/v1/models":
            body = {"object": "list", "data": [{"id": m} for m in self.models]}
        else:
            self.send_error(404)
            return
        raw = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def log_message(self, format: str, *args: Any) -> None:
        pass


@contextlib.contextmanager
def _serving(handler: type[BaseHTTPRequestHandler]) -> Iterator[ThreadingHTTPServer]:
    """`handler` answering on an ephemeral loopback port until the block ends."""
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.fixture
def model_server() -> Iterator[ThreadingHTTPServer]:
    with _serving(_ModelServer) as server:
        yield server


def test_the_probes_reach_a_server_on_this_machine_past_a_proxy(
    monkeypatch: pytest.MonkeyPatch, model_server: ThreadingHTTPServer
) -> None:
    # A proxy that answers nobody: loopback goes direct, as install.sh's curl does.
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
    monkeypatch.setenv("http_proxy", "http://127.0.0.1:9")
    monkeypatch.delenv("NO_PROXY", raising=False)
    monkeypatch.delenv("no_proxy", raising=False)
    root = f"http://127.0.0.1:{model_server.server_address[1]}"
    assert local_llm_preset.ollama_answers(root)
    assert local_llm_preset.served_models(f"{root}/v1/") == {MODEL}
    assert local_llm_preset.ollama_answers(f"{root}/nothing-here") is False
    model_server.shutdown()
    model_server.server_close()
    assert local_llm_preset.ollama_answers(root) is False
    assert local_llm_preset.served_models(f"{root}/v1") is None


def test_a_port_that_answers_with_something_other_than_http_holds_no_model_server() -> None:
    """Fails without the probes' `http.client.HTTPException` catch: urllib passes a bad
    status line through unwrapped, so a first start on a terminal would stop with a
    traceback where another service holds the port."""

    class NotHttp(BaseHTTPRequestHandler):
        def handle(self) -> None:
            while self.rfile.readline() not in (b"\r\n", b"\n", b""):
                pass  # the whole request first, so the probe reads the reply
            self.wfile.write(b"garbage\r\n")

    with _serving(NotHttp) as server:
        root = f"http://127.0.0.1:{server.server_address[1]}"
        assert local_llm_preset.ollama_answers(root) is False
        assert local_llm_preset.served_models(f"{root}/v1") is None


def test_the_probe_sends_a_base_urls_credential_as_the_server_does() -> None:
    """Fails when a base URL's `user:password@` goes anywhere but a Basic Authorization
    header, as the server's httpx sends it: the standard library reads it as part of the
    host, so the banner would say nothing answers a gateway the server reaches, and a
    proxy's CONNECT line would carry it. A redirect within the origin carries it, as the
    server's client sends it there."""
    seen: list[tuple[str, str | None, str | None]] = []

    class Recorded(_ModelServer):
        def do_GET(self) -> None:
            seen.append((self.requestline, self.headers["Host"], self.headers["Authorization"]))
            if self.path == "/gateway/v1/models":
                self.send_response(307)
                self.send_header("Location", "/v1/models")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            super().do_GET()

    with _serving(Recorded) as server:
        host = f"127.0.0.1:{server.server_address[1]}"
        # Escaped as the server reads them: httpx unquotes both halves.
        listed = local_llm_preset.served_models(f"http://us%40er:p%3As@{host}/v1")
        moved = local_llm_preset.served_models(f"http://u:p@{host}/gateway/v1")
    basic = base64.b64encode(b"us@er:p:s").decode()
    assert listed == moved == {MODEL}
    assert seen == [
        ("GET /v1/models HTTP/1.1", host, f"Basic {basic}"),
        ("GET /gateway/v1/models HTTP/1.1", host, f"Basic {base64.b64encode(b'u:p').decode()}"),
        ("GET /v1/models HTTP/1.1", host, f"Basic {base64.b64encode(b'u:p').decode()}"),
    ]


def test_the_probe_takes_a_credential_off_a_host_with_no_port(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when `user:password@` stays in the address: with no port after the host, the
    standard library reads `p@host` as the port and raises an error no probe catches, so
    Lite's start ended on a gateway address the server reaches."""
    sent: list[urllib.request.Request] = []

    def opened(self: Any, request: urllib.request.Request, *args: Any, **kwargs: Any) -> Any:
        sent.append(request)
        raise urllib.error.URLError("refused")

    monkeypatch.setattr(urllib.request.OpenerDirector, "open", opened)
    assert local_llm_preset.served_models("http://u:p@gateway.example/v1") is None
    assert local_llm_preset.ollama_answers("http://u:p@gateway.example") is False
    basic = f"Basic {base64.b64encode(b'u:p').decode()}"
    assert [(r.full_url, r.host, r.unredirected_hdrs.get("Authorization")) for r in sent] == [
        ("http://gateway.example/v1/models", "gateway.example", basic),
        ("http://gateway.example/api/version", "gateway.example", basic),
    ]


def test_the_probe_follows_no_redirect_to_another_address() -> None:
    """The server's model client takes a redirect to another scheme, host or port as the
    answer and sends nothing there: fails when the probe follows it, and says a model is
    served that every server call misses."""
    reached: list[str] = []

    class Elsewhere(_ModelServer):
        def do_GET(self) -> None:
            reached.append(self.path)
            super().do_GET()

    with _serving(Elsewhere) as other:
        target = f"http://127.0.0.1:{other.server_address[1]}/v1/models"

        class Moved(_ModelServer):
            def do_GET(self) -> None:
                self.send_response(307)
                self.send_header("Location", target)
                self.send_header("Content-Length", "0")
                self.end_headers()

        with _serving(Moved) as server:
            root = f"http://u:p@127.0.0.1:{server.server_address[1]}/v1"
            assert local_llm_preset.served_models(root) is None
    assert reached == []


def test_local_llm_ollama_writes_the_preset_owner_only(
    monkeypatch: pytest.MonkeyPatch, data: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], local_llm="ollama")
    assert code == 0 and len(started) == 2
    target = data / lite.SETTINGS_FILE
    assert _settings_file(data) == LITE_PRESET
    assert target.stat().st_mode & 0o777 == 0o600
    assert started[-1].env["LOOM_ENV_FILE"] == str(target)
    out = capsys.readouterr().out.splitlines()
    said = [
        local_llm_preset.CHOSEN.format(model=MODEL),
        local_llm_preset.JOBS_OFF,
        # No model server answers, so the model is not there yet.
        local_llm_preset.PULL.format(model=MODEL),
        local_llm_preset.CONTEXT,
    ]
    assert [line for line in out if line in said] == said
    # A new directory holds no setup saved in Models & keys; loopback needs no allowance
    # and Ollama no address beyond it.
    assert not any("Models & keys" in line or "OLLAMA_HOST" in line for line in out)
    # Run again, it changes nothing and says nothing of it.
    _lite(monkeypatch, data, health=[None, _UP], local_llm="ollama", models={MODEL})
    assert local_llm_preset.CHOSEN.format(model=MODEL) not in capsys.readouterr().out


def test_the_pull_is_not_asked_for_a_model_ollama_serves(
    monkeypatch: pytest.MonkeyPatch, data: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _lite(monkeypatch, data, health=[None, _UP], local_llm="ollama", models={MODEL})
    assert local_llm_preset.PULL.format(model=MODEL) not in capsys.readouterr().out


def test_the_pull_is_asked_of_the_model_server_lites_environment_names(
    monkeypatch: pytest.MonkeyPatch, data: Path
) -> None:
    """Lite's environment wins over loom.env, so the server calls the model server it
    names, in any letter case: fails when the check asks the preset's address or asks
    none."""
    elsewhere = "http://127.0.0.1:9/v1"
    probed: list[str] = []
    env = {"loom_local_llm_base_url": elsewhere}
    _lite(monkeypatch, data, health=[None, _UP], env=env, local_llm="ollama", probed=probed)
    assert _settings_file(data) == LITE_PRESET
    # The write's pull check, then the banner's Ask AI line.
    assert probed == [elsewhere, elsewhere]


def test_the_write_names_and_checks_the_model_lites_environment_sets(
    monkeypatch: pytest.MonkeyPatch, data: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Lite's environment wins over loom.env, so the preset's local provider runs the model
    it names: fails when the write names the preset's model, or asks whether the model
    server serves that one, which it can serve while the shell's model is missing."""
    env = {"LOOM_LLM_MODEL": " llama3.2:3b"}
    _lite(monkeypatch, data, health=[None, _UP], env=env, local_llm="ollama", models={MODEL})
    assert _settings_file(data) == LITE_PRESET
    out = capsys.readouterr().out.splitlines()
    assert local_llm_preset.CHOSEN.format(model="llama3.2:3b") in out
    assert local_llm_preset.PULL.format(model="llama3.2:3b") in out
    assert not [line for line in out if MODEL in line]


def test_loom_local_models_is_the_flags_environment_counterpart(
    monkeypatch: pytest.MonkeyPatch, data: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    asked = _on_terminal(monkeypatch, "y")
    _, _, code = _lite(monkeypatch, data, health=[None, _UP], env={"LOOM_LOCAL_MODELS": "off"})
    assert code == 0 and asked == [] and not (data / lite.SETTINGS_FILE).exists()
    # The flag wins over it.
    env = {"LOOM_LOCAL_MODELS": "off"}
    _, _, code = _lite(monkeypatch, data, health=[None, _UP], env=env, local_llm="ollama")
    assert code == 0 and _settings_file(data) == LITE_PRESET
    (data / lite.SETTINGS_FILE).unlink()
    env = {"LOOM_LOCAL_MODELS": "ollama"}
    _, _, code = _lite(monkeypatch, data, health=[None, _UP], env=env)
    assert code == 0 and _settings_file(data) == LITE_PRESET and asked == []
    capsys.readouterr()
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], env={"LOOM_LOCAL_MODELS": "x"})
    assert (started, code) == ([], 2)
    assert "LOOM_LOCAL_MODELS takes ollama or off: x" in capsys.readouterr().err


def test_a_repeated_start_with_loom_local_models_keeps_the_files_edits(
    monkeypatch: pytest.MonkeyPatch, data: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The SDK's `local_llm="ollama"` sets the variable at every start it makes."""
    env = {"LOOM_LOCAL_MODELS": "ollama"}
    _lite(monkeypatch, data, health=[None, _UP], env=env)
    (data / "metadata").mkdir()  # what the server leaves in a directory it served
    target = data / lite.SETTINGS_FILE
    edited = target.read_text().replace(f"LOOM_LLM_MODEL={MODEL}", "LOOM_LLM_MODEL=qwen3:8b")
    edited = edited.replace("LOOM_LLM_REQUEST_TIMEOUT_S=1800", "LOOM_LLM_REQUEST_TIMEOUT_S=900")
    target.write_text(edited)
    # A later release's default is not the model this machine pulled.
    monkeypatch.setitem(DEFAULT_MODEL_BY_PROVIDER, "local", "another:1b")
    capsys.readouterr()
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=env)
    assert code == 0 and len(started) == 2
    assert target.read_text() == edited
    assert started[-1].env["LOOM_ENV_FILE"] == str(target)
    out = capsys.readouterr().out
    assert "writes nothing" not in out and "Written to" not in out
    # The flag is the one that writes the preset over the file's choice.
    _lite(monkeypatch, data, health=[None, _UP], local_llm="ollama")
    assert _settings_file(data) == {**LITE_PRESET, "LOOM_LLM_MODEL": "another:1b"}
    assert "replacing LOOM_LLM_MODEL, LOOM_LLM_REQUEST_TIMEOUT_S" in capsys.readouterr().out


@pytest.mark.parametrize(
    "where",
    [
        "key in loom.env",
        "key in loom.env named from ~",
        "key in a served directory's loom.env",
        "provider in shell",
        "empty provider in shell",
    ],
)
def test_loom_local_models_writes_nothing_over_another_llm_and_says_so(
    monkeypatch: pytest.MonkeyPatch,
    data: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    where: str,
) -> None:
    """A key in loom.env counts as the user's choice of its provider, so the variable
    writes nothing over it, also when LOOM_ENV_FILE names that file from `~`: fails when
    Lite reads the file at the unexpanded path, where it finds no key and writes the
    preset. The note names the fix for a key the server does not choose from there, and
    on a served directory the LLM saved in Models & keys that the server runs instead."""
    data.mkdir()
    served = where == "key in a served directory's loom.env"
    if served:
        (data / "metadata").mkdir()
    before = {
        "key in loom.env": "OPENAI_API_KEY=sk-mine\n",
        "key in loom.env named from ~": "ANTHROPIC_API_KEY=sk-ant\n",
        "key in a served directory's loom.env": "OPENAI_API_KEY=sk-mine\n",
    }.get(where, "")
    (data / lite.SETTINGS_FILE).write_text(before)
    env = {"LOOM_LOCAL_MODELS": "ollama"}
    shell = where in ("provider in shell", "empty provider in shell")
    if shell:
        # An empty provider too: the server reads it over the preset's line.
        env["LOOM_LLM_PROVIDER"] = "anthropic" if where == "provider in shell" else ""
    elif where == "key in loom.env named from ~":
        env |= {"HOME": str(tmp_path), "USERPROFILE": str(tmp_path)}
        env["LOOM_ENV_FILE"] = f"~/{data.name}/{lite.SETTINGS_FILE}"
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=env)
    assert code == 0 and len(started) == 2
    assert (data / lite.SETTINGS_FILE).read_text() == before
    out = capsys.readouterr().out
    assert "`loom" not in out
    if shell:
        # The variable to unset first: the option refuses while the shell wins over the
        # preset it writes, and this start serves the directory, so the variable would not
        # write on the next.
        assert (
            "! LOOM_LOCAL_MODELS=ollama writes nothing: LOOM_LLM_PROVIDER in Lite's environment "
            "wins over every settings file, so the local-LLM preset would not choose the LLM "
            "(unset it, then start with the `--local-llm ollama` option)\n"
        ) in out
        return
    # The option alone, which every launcher of Lite takes.
    provider = "anthropic" if where == "key in loom.env named from ~" else "openai"
    key = KEY_ENV_BY_PROVIDER[provider]
    saved = " unless an LLM is saved in Models & keys" if served else ""
    assert (
        f"! LOOM_LOCAL_MODELS=ollama writes nothing: {key} in loom.env counts as choosing its "
        "provider, but the server Lite starts chooses its provider before it copies that "
        f"file's keys into its environment, so it runs the fake LLM{saved} (export {key}, or "
        f"set LOOM_LLM_PROVIDER={provider} in loom.env; the `--local-llm ollama` option writes "
        "the local-LLM preset over it)\n"
    ) in out


def _sdk_adds(monkeypatch: pytest.MonkeyPatch, data: Path) -> dict[str, str]:
    """What `loom.lite.start(local_llm="ollama")` adds to the application's environment
    for the Lite it starts on `data`, read from a start whose Lite exits at once."""
    envs: list[dict[str, str]] = []

    class Exited:
        returncode = 1

        def poll(self) -> int:
            return 1

    def popen(argv: list[str], **kwargs: Any) -> Exited:
        envs.append(kwargs["env"])
        return Exited()

    monkeypatch.setattr(sdk_lite, "command", lambda: ["clickhouse-loom-lite"])
    monkeypatch.setattr(sdk_lite.subprocess, "Popen", popen)
    monkeypatch.setattr(sdk_lite.time, "sleep", lambda s: None)
    with pytest.raises(RuntimeError):
        sdk_lite.start(data, local_llm="ollama")
    return {k: v for k, v in envs[0].items() if os.environ.get(k) != v}


@pytest.mark.parametrize("how", ["variable", "sdk"])
@pytest.mark.parametrize("where", ["environment", "loom.env"])
def test_a_local_provider_without_the_presets_other_lines_is_said(
    monkeypatch: pytest.MonkeyPatch,
    data: Path,
    capsys: pytest.CaptureFixture[str],
    how: str,
    where: str,
) -> None:
    """A bare LOOM_LLM_PROVIDER=local, in Lite's environment or in loom.env, chooses an
    LLM, so the variable and the SDK's `local_llm` write nothing on a new directory, and
    the start says so: that LLM runs without the preset's other lines (the hosted request
    timeout, the conflict resolver and entity tagging on). Fails when the note is quiet
    whenever the provider is local, or once loom.env chooses it with no other line."""
    before = None
    if where == "environment":
        monkeypatch.setenv("LOOM_LLM_PROVIDER", "local")
    else:
        before = "LOOM_LLM_PROVIDER=local\n"
        data.mkdir()
        (data / lite.SETTINGS_FILE).write_text(before)
    env = _sdk_adds(monkeypatch, data) if how == "sdk" else {"LOOM_LOCAL_MODELS": "ollama"}
    assert env == {"LOOM_LOCAL_MODELS": "ollama"}
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=env)
    assert code == 0 and len(started) == 2
    file = data / lite.SETTINGS_FILE
    assert (file.read_text() if file.exists() else None) == before
    assert (
        "! LOOM_LOCAL_MODELS=ollama writes nothing: the environment or loom.env chooses an LLM "
        "(the `--local-llm ollama` option writes the local-LLM preset over it)\n"
    ) in capsys.readouterr().out
    # The option writes the preset under that provider, which reads as the preset's own;
    # then loom.env holds every preset line, and a repeated start says nothing.
    _lite(monkeypatch, data, health=[None, _UP], local_llm="ollama")
    assert _settings_file(data) == LITE_PRESET
    capsys.readouterr()
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=env)
    assert code == 0 and len(started) == 2
    assert "writes nothing" not in capsys.readouterr().out


def test_the_whole_preset_in_lites_environment_is_not_said(
    monkeypatch: pytest.MonkeyPatch, data: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Every preset key in Lite's environment, which wins over loom.env, runs the local
    provider with the preset's lines, a model and timeout edited there included, so
    LOOM_LOCAL_MODELS=ollama writes nothing and says nothing, on a new directory and on a
    served one. Fails when the note is quiet only once loom.env chooses the local
    provider."""
    edited = {**LITE_PRESET, "LOOM_LLM_MODEL": "qwen3:8b", "LOOM_LLM_REQUEST_TIMEOUT_S": "900"}
    env = {**edited, "LOOM_LOCAL_MODELS": "ollama"}
    for served in (False, True):
        if served:
            (data / "metadata").mkdir()
        started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=env)
        assert code == 0 and len(started) == 2
        assert not (data / lite.SETTINGS_FILE).exists()
        assert "writes nothing" not in capsys.readouterr().out
    loaded = Settings(_env_file=None, storage="chdb")  # type: ignore[call-arg]
    assert (loaded.llm_provider, loaded.llm_model) == ("local", "qwen3:8b")


@pytest.mark.parametrize("held", ["provider", "preset"])
def test_a_yaml_settings_file_choosing_the_llm_is_named_and_its_preset_lines_count(
    monkeypatch: pytest.MonkeyPatch,
    data: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    held: str,
) -> None:
    """The YAML file LOOM_SETTINGS_FILE names is read by Lite's settings as by the
    server's. With only `llm_provider: local` there, LOOM_LOCAL_MODELS=ollama writes
    nothing and the note names that file beside the environment and loom.env; with every
    preset key there, the local provider runs with the preset's lines and the start says
    nothing. Fails when the note names only the environment and loom.env, or when the
    preset's lines are looked for in those two alone."""
    lines = LITE_PRESET if held == "preset" else {"LOOM_LLM_PROVIDER": "local"}
    yaml_file = tmp_path / "loom.yaml"
    yaml_file.write_text(
        "version: 1\nsettings:\n"
        + "".join(
            f"  {k.removeprefix('LOOM_').lower()}: {json.dumps(v)}\n" for k, v in lines.items()
        )
    )
    monkeypatch.setenv("LOOM_SETTINGS_FILE", str(yaml_file))
    env = {"LOOM_LOCAL_MODELS": "ollama"}
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=env)
    assert code == 0 and len(started) == 2
    assert not (data / lite.SETTINGS_FILE).exists()
    out = capsys.readouterr().out
    if held == "preset":
        assert "writes nothing" not in out
    else:
        assert (
            "! LOOM_LOCAL_MODELS=ollama writes nothing: the environment, loom.env or the file "
            "LOOM_SETTINGS_FILE names chooses an LLM (the `--local-llm ollama` option writes "
            "the local-LLM preset over it)\n"
        ) in out


@pytest.mark.parametrize(
    ("shell", "before", "said"),
    [
        (
            {"LOOM_LLM_PROVIDER": "anthropic", "ANTHROPIC_API_KEY": "sk-ant"},
            None,
            "LOOM_LLM_PROVIDER in Lite's environment wins over every settings file, so the "
            "local-LLM preset would not choose the LLM: unset it",
        ),
        (
            {"LOOM_LLM_PROVIDER": ""},
            "LOOM_LLM_PROVIDER=openai\n",
            "LOOM_LLM_PROVIDER in Lite's environment wins over every settings file, so the "
            "local-LLM preset would not choose the LLM: unset it",
        ),
        (
            {"LOOM_LLM_PROVIDER": "openai", "LOOM_LLM_MODEL": "gpt-6-luna"},
            None,
            "LOOM_LLM_PROVIDER and LOOM_LLM_MODEL in Lite's environment win over every "
            "settings file, so the local-LLM preset would not choose the LLM: unset them",
        ),
        pytest.param(
            {"loom_llm_provider": "anthropic", "ANTHROPIC_API_KEY": "sk-ant"},
            None,
            "loom_llm_provider in Lite's environment wins over every settings file, so the "
            "local-LLM preset would not choose the LLM: unset it",
            marks=_POSIX_CASE,
        ),
    ],
    ids=["provider", "empty provider", "both", "lower case"],
)
def test_the_flag_refuses_while_lites_environment_chooses_another_llm(
    monkeypatch: pytest.MonkeyPatch,
    data: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    shell: dict[str, str],
    before: str | None,
    said: str,
) -> None:
    """Fails when the option writes the preset under such a variable: the server would read
    the shell's provider over loom.env's, and run neither LLM it names (an Anthropic call
    for an Ollama model). An empty provider counts, as the server reads it, and so does a
    name in another letter case."""
    data.mkdir()
    target = data / lite.SETTINGS_FILE
    if before is not None:
        target.write_text(before)
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=shell, local_llm="ollama")
    assert (started, code) == ([], 2)
    assert capsys.readouterr() == ("", f"✗ {said}, then start again\n")
    if before is None:
        assert not target.exists()
    else:
        assert target.read_text() == before
    # Why: under this shell the preset's own lines load another LLM.
    preset = tmp_path / "preset.env"
    preset.write_text("".join(f"{k}={v}\n" for k, v in LITE_PRESET.items()))
    loaded = Settings(_env_file=str(preset), storage="chdb")  # type: ignore[call-arg]
    assert (loaded.llm_provider, loaded.llm_model) != ("local", MODEL)


@pytest.mark.parametrize("asked_by", ["the option", "the variable"])
def test_a_preset_lites_settings_refuse_is_not_written(
    monkeypatch: pytest.MonkeyPatch,
    data: Path,
    capsys: pytest.CaptureFixture[str],
    asked_by: str,
) -> None:
    """Fails when the preset is written before Lite's settings load from it: under a
    required gateway, the preset's model server on this machine is refused, and a file
    that kept the preset would stop every later start, `--local-llm off` included,
    before the option is read."""
    shell = {
        "LOOM_INFERENCE_GATEWAY_REQUIRED": "true",
        "LOOM_INFERENCE_GATEWAY_HOSTS": "gateway.example",
        "LOOM_OPENAI_BASE_URL": "https://gateway.example/v1",
        "LOOM_ANTHROPIC_BASE_URL": "https://gateway.example",
    }
    data.mkdir()
    target = data / lite.SETTINGS_FILE
    target.write_text("LOOM_LOG_LEVEL=INFO\n")
    if asked_by == "the option":
        started, _, code = _lite(
            monkeypatch, data, health=[None, _UP], env=shell, local_llm="ollama"
        )
    else:
        env = {**shell, "LOOM_LOCAL_MODELS": "ollama"}
        started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=env)
    assert (started, code) == ([], 2)
    out, err = capsys.readouterr()
    assert local_llm_preset.CHOSEN.format(model=MODEL) not in out
    assert err.startswith(f"✗ the local-LLM preset is not written to {target.resolve()}: ")
    assert "LOOM_LOCAL_LLM_BASE_URL at a host in LOOM_INFERENCE_GATEWAY_HOSTS" in err
    assert target.read_text() == "LOOM_LOG_LEVEL=INFO\n"
    assert sorted(p.name for p in data.iterdir()) == [lite.SETTINGS_FILE]
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=shell, local_llm="off")
    assert code == 0 and len(started) == 2


def test_a_terminal_start_is_not_asked_about_a_preset_lites_settings_refuse(
    monkeypatch: pytest.MonkeyPatch, data: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the question is asked under settings that refuse the preset: the yes
    ends the start at the refusal, and each later start asks again."""
    shell = {
        "LOOM_INFERENCE_GATEWAY_REQUIRED": "true",
        "LOOM_INFERENCE_GATEWAY_HOSTS": "gateway.example",
        "LOOM_OPENAI_BASE_URL": "https://gateway.example/v1",
        "LOOM_ANTHROPIC_BASE_URL": "https://gateway.example",
    }
    asked = _on_terminal(monkeypatch, "y")
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=shell, ollama=True)
    assert code == 0 and len(started) == 2
    assert asked == []
    assert not (data / lite.SETTINGS_FILE).exists()
    assert "✗" not in capsys.readouterr().err


def test_the_question_checks_the_data_directory_is_private_before_copying_loom_env_into_it(
    monkeypatch: pytest.MonkeyPatch, data: Path
) -> None:
    """Fails when the settings check before the question copies the settings file into a
    data directory not yet found private: the file can hold keys, which on Windows every
    account that reads that directory could read."""
    copied: list[str] = []

    def shared(directory: Path) -> None:
        raise SystemExit(f"Use a private Loom Lite directory. Check who can access {directory}.")

    def refused_with(text: str, _data: Path) -> str | None:
        copied.append(text)
        return None

    monkeypatch.setattr(lite, "_check_private", shared)
    monkeypatch.setattr(lite, "_refused_with", refused_with)
    asked = _on_terminal(monkeypatch, "y")
    with pytest.raises(SystemExit, match="private Loom Lite directory"):
        _lite(monkeypatch, data, health=[None, _UP], ollama=True)
    assert copied == [] and asked == []


def test_the_question_leaves_the_directory_a_symlinked_loom_env_is_in_to_the_write(
    monkeypatch: pytest.MonkeyPatch, data: Path, tmp_path: Path
) -> None:
    """Fails when the question checks the directory a symlinked `loom.env` points into:
    only a rewrite takes that directory's access list, so a start whose person declines
    serves however others can read that directory."""
    kept = tmp_path / "shared" / "loom.env"
    kept.parent.mkdir()
    kept.write_text("LOOM_LOG_LEVEL=INFO\n")
    data.mkdir()
    try:
        (data / lite.SETTINGS_FILE).symlink_to(kept)
    except (OSError, NotImplementedError) as e:  # Windows without the privilege
        pytest.skip(f"no symlink on this system: {e}")
    checked: list[Path] = []

    def private(directory: Path) -> None:
        if directory == kept.parent.resolve():
            raise SystemExit(
                f"Use a private Loom Lite directory. Check who can access {directory}."
            )
        checked.append(directory)

    monkeypatch.setattr(lite, "_check_private", private)
    asked = _on_terminal(monkeypatch, "n")
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], ollama=True)
    assert code == 0 and len(started) == 2 and len(asked) == 1
    assert set(checked) == {data}
    assert kept.read_text() == "LOOM_LOG_LEVEL=INFO\n"


@pytest.mark.parametrize(
    "shell",
    [
        {"LOOM_LLM_PROVIDER": "local", "LOOM_LLM_MODEL": MODEL},
        {"LOOM_LLM_PROVIDER": " Local"},
        {"ANTHROPIC_API_KEY": "sk-ant"},
    ],
    ids=["the presets llm", "a spelling of its provider", "a provider key"],
)
def test_the_flag_writes_while_lites_environment_leaves_the_llm_to_the_preset(
    monkeypatch: pytest.MonkeyPatch,
    data: Path,
    capsys: pytest.CaptureFixture[str],
    shell: dict[str, str],
) -> None:
    """The server reads these as the preset's LLM, or a key as one the preset's provider
    overrides, so nothing refuses."""
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=shell, local_llm="ollama")
    assert code == 0 and len(started) == 2
    assert _settings_file(data) == LITE_PRESET
    printed = capsys.readouterr()
    assert "✗" not in printed.err
    assert local_llm_preset.CHOSEN.format(model=MODEL) in printed.out.splitlines()
    env_file = str(data / lite.SETTINGS_FILE)
    loaded = Settings(_env_file=env_file, storage="chdb")  # type: ignore[call-arg]
    assert (loaded.llm_provider, loaded.llm_model) == ("local", MODEL)


def test_the_environments_llm_is_refused_ahead_of_loom_env_file(
    monkeypatch: pytest.MonkeyPatch, data: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """One refusal per start, the shell's first: LOOM_ENV_FILE's fix, the preset's lines in
    the file it names, would lose to the shell too."""
    other = tmp_path / "other.env"
    other.write_text("# mine\n")
    env = {"LOOM_ENV_FILE": str(other), "LOOM_LLM_PROVIDER": "anthropic"}
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=env, local_llm="ollama")
    assert (started, code) == ([], 2)
    err = capsys.readouterr().err
    assert err.startswith("✗ LOOM_LLM_PROVIDER in Lite's environment wins over every settings")
    assert "LOOM_ENV_FILE" not in err
    assert other.read_text() == "# mine\n" and not (data / lite.SETTINGS_FILE).exists()


# `python -m server.cli <args>` up to `uvicorn.run`, which prints the LLM the settings load
# and whether its calls run on the fake client.
_SERVE_UNTIL_UVICORN = """
import json, runpy, sys, uvicorn
def run(*args, **kwargs):
    from server.llm.client import llm_is_fake
    from server.settings import settings
    llm = [settings.llm_provider, settings.llm_model, settings.local_llm_base_url]
    print(json.dumps([*llm, llm_is_fake()]))
uvicorn.run = run
runpy.run_module("server.cli", run_name="__main__", alter_sys=True)
"""
# `_lite` puts its fake children in subprocess.Popen.
_POPEN = subprocess.Popen


def _loaded(server: Any) -> tuple[str, str, str, bool]:
    """The provider, model and local base URL the server Lite started loads, and whether
    its model calls run on the fake client: its command and environment run in a process
    of their own, through the CLI's dotenv load, up to uvicorn."""
    assert server.argv[1:3] == ["-m", "server.cli"]
    command = [sys.executable, "-c", _SERVE_UNTIL_UVICORN, *server.argv[3:]]
    pipe = subprocess.PIPE
    with _POPEN(command, env=server.env, cwd=REPO_ROOT, stdout=pipe, stderr=pipe) as child:
        out, err = child.communicate()
    assert child.returncode == 0, err.decode()
    provider, model, base_url, fake = json.loads(out.decode().splitlines()[-1])
    return provider, model, base_url, fake


def _served(server: Any) -> tuple[str, str, str]:
    """The provider, model and local base URL the server Lite started loads (`_loaded`)."""
    provider, model, base_url, _ = _loaded(server)
    return provider, model, base_url


@_POSIX_CASE
def test_the_server_lite_starts_reads_its_environment_as_lite_finds_it(
    monkeypatch: pytest.MonkeyPatch, data: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The refusal and the warning name the variables that win over loom.env in the server
    Lite starts, a lower-case name too, as `_environ` finds them; that follows the server's
    load order, its settings before its copy of loom.env. Fails when Lite matches the
    names' case, or when the server copies loom.env before it loads its settings."""
    data.mkdir()
    (data / lite.SETTINGS_FILE).write_text("".join(f"{k}={v}\n" for k, v in LITE_PRESET.items()))
    elsewhere = "http://127.0.0.1:9/v1"
    shell = {"loom_llm_provider": "anthropic", "loom_local_llm_base_url": elsewhere}
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=shell, local_llm="ollama")
    assert (started, code) == ([], 2)
    assert capsys.readouterr().err.startswith("✗ loom_llm_provider in Lite's environment wins")
    # The spelling the warning names, were the option to reach the write.
    assert lite._environ("LOOM_LOCAL_LLM_BASE_URL") == ("loom_local_llm_base_url", elsewhere)
    (_, server), _, code = _lite(monkeypatch, data, health=[None, _UP], env=shell)
    assert code == 0
    assert _served(server) == ("anthropic", MODEL, elsewhere)


def test_the_edit_replaces_and_names_the_value_the_server_reads_where_spellings_repeat(
    monkeypatch: pytest.MonkeyPatch, data: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """dotenv keeps a repeated key in its first place with its last value, and the settings
    then take the spellings of a key in that order, the later place winning: the server
    reads the lower-case line's provider, which the edit replaces and names."""
    data.mkdir()
    target = data / lite.SETTINGS_FILE
    spellings = "LOOM_LLM_PROVIDER=openai\nloom_llm_provider=anthropic\nLOOM_LLM_PROVIDER=local\n"
    target.write_text(spellings)
    (_, server), _, _ = _lite(monkeypatch, data, health=[None, _UP])
    assert _served(server)[0] == "anthropic"
    capsys.readouterr()
    (_, server), _, code = _lite(monkeypatch, data, health=[None, _UP], local_llm="ollama")
    assert code == 0
    assert f"  Written to {target.resolve()}, replacing LOOM_LLM_PROVIDER\n" in (
        capsys.readouterr().out
    )
    assert _served(server) == ("local", MODEL, local_llm_preset.LITE_BASE_URL)


@pytest.mark.parametrize("where", ["loom.env", "named", "named from ~"])
def test_a_key_only_in_the_settings_file_is_kept_and_the_note_names_a_fix_the_server_reads(
    monkeypatch: pytest.MonkeyPatch,
    data: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    where: str,
) -> None:
    """A provider's key only in the settings file Lite reads, its own loom.env or the file
    LOOM_ENV_FILE names (also from `~`), counts as the user's choice of its provider, so
    LOOM_LOCAL_MODELS=ollama writes nothing over it; but the server Lite starts chooses
    its provider before it copies the file's keys into its environment and runs the fake
    LLM, so the note says so and names the fixes, each of which the server reads:
    LOOM_LLM_PROVIDER in that file, or the key exported. A file named from `~` is said by
    its expanded path. Fails when the note says the file chooses an LLM for such a key,
    names a fix the server does not read, or when the server gets a `~` LOOM_ENV_FILE
    unexpanded, whose dotenv copy then finds no key."""
    data.mkdir()
    own = data / lite.SETTINGS_FILE
    named = where != "loom.env"
    file = tmp_path / "other.env" if named else own
    file.write_text("OPENAI_API_KEY=sk-file\n")
    env = {"LOOM_LOCAL_MODELS": "ollama"}
    if where == "named":
        env["LOOM_ENV_FILE"] = str(file)
    elif where == "named from ~":
        env |= {"HOME": str(tmp_path), "USERPROFILE": str(tmp_path)}
        env["LOOM_ENV_FILE"] = f"~/{file.name}"
    (_, server), _, code = _lite(monkeypatch, data, health=[None, _UP], env=env)
    assert code == 0 and file.read_text() == "OPENAI_API_KEY=sk-file\n"
    # The path Lite prints: a `~` expanded, with HOME still the test's directory.
    shown = os.path.expanduser(env["LOOM_ENV_FILE"]) if named else lite.SETTINGS_FILE
    after = (
        f"; LOOM_ENV_FILE names {shown}, and Lite writes the local-LLM preset only into {own}"
        if named
        else ""
    )
    option = (
        "" if named else "; the `--local-llm ollama` option writes the local-LLM preset over it"
    )
    assert (
        f"! LOOM_LOCAL_MODELS=ollama writes nothing: OPENAI_API_KEY in {shown} counts as "
        "choosing its provider, but the server Lite starts chooses its provider before it "
        "copies that file's keys into its environment, so it runs the fake LLM (export "
        f"OPENAI_API_KEY, or set LOOM_LLM_PROVIDER=openai in {shown}{option}){after}\n"
    ) in capsys.readouterr().out
    provider, _, _, fake = _loaded(server)
    assert (provider, fake) == ("fake", True)
    # Each fix the note names (the exported key on loom.env alone, since each server run
    # takes seconds): the server runs OpenAI on the key, and the note is the one for an LLM
    # the server reads, which a named file leaves to the LOOM_ENV_FILE sentence.
    plain = "the environment or loom.env chooses an LLM (the `--local-llm ollama` option"
    fixes = [("LOOM_LLM_PROVIDER=openai\n", {}), ("", {"OPENAI_API_KEY": "sk-file"})]
    for line, shell in fixes[: 1 if named else 2]:
        file.write_text(f"OPENAI_API_KEY=sk-file\n{line}")
        (_, server), _, code = _lite(monkeypatch, data, health=[None, _UP], env=env | shell)
        assert code == 0 and file.read_text() == f"OPENAI_API_KEY=sk-file\n{line}"
        out = capsys.readouterr().out
        assert "counts as choosing" not in out and (plain in out) is not named
        provider, model, _, fake = _loaded(server)
        assert (provider, model, fake) == ("openai", DEFAULT_MODEL_BY_PROVIDER["openai"], False)
    assert not named or not own.exists()


@pytest.mark.parametrize("served", [True, False])
def test_loom_local_models_writes_only_on_the_first_start_of_a_new_directory(
    monkeypatch: pytest.MonkeyPatch, data: Path, capsys: pytest.CaptureFixture[str], served: bool
) -> None:
    """A directory Lite has served can hold an LLM saved in Models & keys, which its store
    keeps and neither the environment nor loom.env shows."""
    data.mkdir()
    if served:
        (data / "metadata").mkdir()
    started, _, code = _lite(
        monkeypatch, data, health=[None, _UP], env={"LOOM_LOCAL_MODELS": "ollama"}
    )
    assert code == 0 and len(started) == 2
    out = capsys.readouterr().out
    if not served:
        assert _settings_file(data) == LITE_PRESET
        assert "writes nothing" not in out
        return
    assert not (data / lite.SETTINGS_FILE).exists()
    assert (
        "! LOOM_LOCAL_MODELS=ollama writes nothing: Lite has served this directory, which can "
        "hold an LLM saved in Models & keys (the `--local-llm ollama` option writes the "
        "local-LLM preset)\n"
    ) in out
    assert "`loom" not in out


@pytest.mark.parametrize(
    ("key", "where"),
    [
        ("LOOM_LLM_MODEL", "loom.env"),
        ("LOOM_LLM_MODEL", "shell"),
        ("LOOM_LLM_PROVIDER", "loom.env"),
        ("OPENAI_API_KEY", "loom.env"),
        ("OPENAI_API_KEY", "shell"),
    ],
)
def test_an_empty_llm_setting_chooses_no_llm(
    monkeypatch: pytest.MonkeyPatch,
    data: Path,
    capsys: pytest.CaptureFixture[str],
    key: str,
    where: str,
) -> None:
    """An empty LOOM_LLM_MODEL or key, or an empty LOOM_LLM_PROVIDER in loom.env, leaves the
    server on the fake LLM, so the variable fills it. An empty provider in Lite's
    environment wins over the preset's, so it writes nothing there (the case "empty
    provider in shell" above)."""
    data.mkdir()
    (data / lite.SETTINGS_FILE).write_text(f"{key}=\n" if where == "loom.env" else "")
    env = {"LOOM_LOCAL_MODELS": "ollama"}
    if where == "shell":
        env[key] = ""
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=env)
    assert code == 0 and len(started) == 2
    # A line the preset does not set stays as it was.
    kept = {key: ""} if where == "loom.env" and key not in LITE_PRESET else {}
    assert _settings_file(data) == {**kept, **LITE_PRESET}
    assert "writes nothing" not in capsys.readouterr().out


@pytest.mark.parametrize(
    ("answer", "takes"),
    [("", True), ("y", True), ("Yes", True), (" y", True), ("n", False), (" n ", False)],
)
def test_a_new_directory_on_a_terminal_is_asked_when_ollama_answers(
    monkeypatch: pytest.MonkeyPatch, data: Path, answer: str, takes: bool
) -> None:
    asked = _on_terminal(monkeypatch, answer)
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], ollama=True)
    assert code == 0 and len(started) == 2
    assert asked == [local_llm_preset.OFFER.format(model=MODEL)]
    assert (data / lite.SETTINGS_FILE).exists() is takes
    # What the server started with is what the person chose.
    if takes:
        assert _settings_file(data) == LITE_PRESET


def test_the_end_of_input_declines_and_ctrl_c_stops_the_start(
    monkeypatch: pytest.MonkeyPatch, data: Path
) -> None:
    _on_terminal(monkeypatch, EOFError)
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], ollama=True)
    assert code == 0 and len(started) == 2 and not (data / lite.SETTINGS_FILE).exists()
    _on_terminal(monkeypatch, KeyboardInterrupt)
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], ollama=True)
    assert (started, code) == ([], 130) and not (data / lite.SETTINGS_FILE).exists()
    # Asked before the lock: nothing holds the directory afterwards.
    lock = lite._lock(data)
    assert lock is not None
    os.close(lock)


@pytest.mark.parametrize(
    "case",
    ["no terminal", "served before", "key in loom.env", "provider in shell", "model", "no ollama"],
)
def test_no_one_is_asked_without_a_terminal_a_new_directory_ollama_or_with_an_llm_chosen(
    monkeypatch: pytest.MonkeyPatch, data: Path, case: str
) -> None:
    asked = _on_terminal(monkeypatch, "y")
    data.mkdir()
    before = "OPENAI_API_KEY=sk-mine\n" if case == "key in loom.env" else ""
    (data / lite.SETTINGS_FILE).write_text(before)
    env = {}
    if case == "no terminal":
        monkeypatch.setattr(lite, "_on_terminal", lambda: False)
    elif case == "served before":
        (data / "metadata").mkdir()
    elif case == "provider in shell":
        env["LOOM_LLM_PROVIDER"] = "anthropic"
    elif case == "model":
        env["LOOM_LLM_MODEL"] = "llama3.2:3b"
    _, _, code = _lite(monkeypatch, data, health=[None, _UP], env=env, ollama=case != "no ollama")
    assert code == 0 and asked == []
    assert (data / lite.SETTINGS_FILE).read_text() == before


@pytest.mark.parametrize(
    ("flags", "asks"),
    [({}, True), (_EPHEMERAL, False), (_PIPED, False), (_EPHEMERAL | _PIPED, False)],
    ids=["foreground", "ephemeral", "stop on stdin close", "both"],
)
def test_an_ephemeral_start_or_one_that_stops_on_stdin_close_is_never_asked(
    monkeypatch: pytest.MonkeyPatch,
    data: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    flags: dict[str, Any],
    asks: bool,
) -> None:
    """On a terminal, with Ollama answering and no LLM chosen. An ephemeral start's
    answer would go with its directory; the standard input of a start that stops on
    stdin close is its caller's stop request, which a question must not read."""
    asked = _on_terminal(monkeypatch, "y")
    _stdin(monkeypatch, lambda: False)
    if flags.get("ephemeral"):
        data = _ephemeral(monkeypatch, tmp_path)
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], ollama=True, flags=flags)
    assert code == 0 and len(started) == 2
    assert asked == ([local_llm_preset.OFFER.format(model=MODEL)] if asks else [])
    assert (local_llm_preset.CHOSEN.format(model=MODEL) in capsys.readouterr().out) is asks


@pytest.mark.parametrize("how", ["option", "variable"])
def test_a_start_that_stops_on_stdin_close_takes_the_preset_from_the_option_or_the_variable(
    monkeypatch: pytest.MonkeyPatch,
    data: Path,
    capsys: pytest.CaptureFixture[str],
    how: str,
) -> None:
    """Such a start is never asked, since its standard input is its caller's, but the
    option and the variable still write the preset on a new directory."""
    _stdin(monkeypatch, lambda: False)
    env = {"LOOM_LOCAL_MODELS": "ollama"} if how == "variable" else {}
    started, _, code = _lite(
        monkeypatch,
        data,
        health=[None, _UP],
        env=env,
        flags=_PIPED,
        local_llm="ollama" if how == "option" else None,
    )
    assert code == 0 and len(started) == 2
    assert _settings_file(data) == LITE_PRESET
    assert started[-1].env["LOOM_ENV_FILE"] == str(data / lite.SETTINGS_FILE)
    assert local_llm_preset.CHOSEN.format(model=MODEL) in capsys.readouterr().out


def _recorded(monkeypatch: pytest.MonkeyPatch) -> tuple[dict[Path, str], list[Any]]:
    """What Lite writes (path: text), and the settings each child environment is built
    from, which an ephemeral start removes with its directory."""
    written: dict[Path, str] = {}
    loaded: list[Any] = []
    write, server_env = lite.write_private, lite._server_env

    def record(path: Path, text: str, **kw: Any) -> None:
        written[Path(path)] = text
        write(path, text, **kw)

    def env_of(settings: Any, *args: Any, **kw: Any) -> dict[str, str]:
        loaded.append(settings)
        return server_env(settings, *args, **kw)

    monkeypatch.setattr(lite, "write_private", record)
    monkeypatch.setattr(lite, "_server_env", env_of)
    return written, loaded


@pytest.mark.parametrize("how", ["option", "variable"])
def test_an_ephemeral_start_takes_the_preset_into_its_own_directory_for_that_run(
    monkeypatch: pytest.MonkeyPatch,
    data: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    how: str,
) -> None:
    """Each ephemeral directory is new, so the option and the variable both write the
    preset into it; the server reads it there, and it goes with the directory. The
    ready file holds what it holds on any start."""
    scratch = _ephemeral(monkeypatch, tmp_path)
    kept, ready = tmp_path / "kept", tmp_path / "ready.json"
    written, loaded = _recorded(monkeypatch)
    env = {"LOOM_CHDB_PATH": str(kept), "HOME": str(tmp_path / "home")}
    if how == "variable":
        env["LOOM_LOCAL_MODELS"] = "ollama"
    (_, server), _, code = _lite(
        monkeypatch,
        scratch,
        health=[None, _UP],
        env=env,
        flags=_EPHEMERAL | {"ready_file": str(ready)},
        local_llm="ollama" if how == "option" else None,
    )
    assert code == 0
    settings_file = scratch / lite.SETTINGS_FILE
    assert dotenv_values(stream=io.StringIO(written[settings_file])) == LITE_PRESET
    assert server.env["LOOM_ENV_FILE"] == str(settings_file)
    assert [(s.llm_provider, s.llm_model) for s in loaded] == [("local", MODEL)]
    out = capsys.readouterr().out
    assert f"  Written to {settings_file}\n" in out
    assert f"Settings:   {settings_file} (read at start)" in out
    assert f"Data:       {scratch} (removed when Loom Lite stops)" in out
    assert set(json.loads(written[ready])) == {"pid", "server_pid", "port", "url", "path"}
    assert json.loads(written[ready])["path"] == str(scratch)
    # Written for that run alone: nothing outside the directory, which is gone.
    assert set(written) == {settings_file, scratch / lite.RUNNING_FILE, ready}
    assert not scratch.exists() and not kept.exists() and not (tmp_path / "home").exists()


@pytest.mark.parametrize("chosen", ["environment", "named file"])
def test_an_ephemeral_start_with_an_llm_chosen_writes_no_settings_file(
    monkeypatch: pytest.MonkeyPatch,
    data: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    chosen: str,
) -> None:
    """The variable's note names the file LOOM_ENV_FILE names, and the directory's own
    loom.env without its path, which is gone once the start exits."""
    scratch = _ephemeral(monkeypatch, tmp_path)
    written, _ = _recorded(monkeypatch)
    other = tmp_path / "other.env"
    env = {"LOOM_LOCAL_MODELS": "ollama"}
    if chosen == "environment":
        env["OPENAI_API_KEY"] = "sk-mine"
    else:
        other.write_text("LOOM_LLM_PROVIDER=openai\n")
        env["LOOM_ENV_FILE"] = str(other)
    _, _, code = _lite(monkeypatch, scratch, health=[None, _UP], env=env, flags=_EPHEMERAL)
    assert code == 0 and scratch / lite.SETTINGS_FILE not in written
    out = capsys.readouterr().out
    if chosen == "environment":
        assert "! LOOM_LOCAL_MODELS=ollama writes nothing: the environment" in out
        assert "Settings:   no settings file (read at start)" in out
    else:
        assert (
            f"! LOOM_LOCAL_MODELS=ollama writes nothing: LOOM_ENV_FILE names {other}, and "
            f"Lite writes the local-LLM preset only into its temporary directory's "
            f"{lite.SETTINGS_FILE}\n"
        ) in out
        assert f"Settings:   {other} (read at start)" in out
        assert other.read_text() == "LOOM_LLM_PROVIDER=openai\n"
    assert f"{scratch}{os.sep}{lite.SETTINGS_FILE}" not in out


@pytest.mark.parametrize("named", ["other.env", ""])
@pytest.mark.parametrize("how", ["option", "variable"])
def test_an_ephemeral_start_never_writes_the_file_loom_env_file_names(
    monkeypatch: pytest.MonkeyPatch,
    data: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    how: str,
    named: str,
) -> None:
    """Lite edits only its directory's own file, an ephemeral one's too, and an empty
    LOOM_ENV_FILE reads none: the option, and the variable with no LLM chosen, refuse,
    nothing is written, and the directory goes. The refusal names the directory's
    loom.env without its path, which is gone once the start exits."""
    scratch = _ephemeral(monkeypatch, tmp_path)
    written, _ = _recorded(monkeypatch)
    other = tmp_path / "other.env"
    other.write_text("LOOM_DEFAULT_NAMESPACE=mine\n")
    env = {"LOOM_ENV_FILE": str(other) if named else ""}
    if how == "variable":
        env["LOOM_LOCAL_MODELS"] = "ollama"
    started, _, code = _lite(
        monkeypatch,
        scratch,
        health=[None, _UP],
        env=env,
        flags=_EPHEMERAL,
        local_llm="ollama" if how == "option" else None,
    )
    assert (started, code, written) == ([], 2, {})
    assert other.read_text() == "LOOM_DEFAULT_NAMESPACE=mine\n" and not scratch.exists()
    err = capsys.readouterr().err
    where = f"LOOM_ENV_FILE names {other}" if named else "LOOM_ENV_FILE is empty"
    there = "in the file it names" if named else "in Lite's environment"
    assert (
        f"✗ {where}, and Lite writes the local-LLM preset only into its temporary "
        f"directory's {lite.SETTINGS_FILE}: unset LOOM_ENV_FILE, or set these lines {there}"
    ) in err
    assert str(scratch) not in err


class _Tty:
    def isatty(self) -> bool:
        return True

    def fileno(self) -> int:
        return 0


@pytest.mark.parametrize(
    ("case", "asks"),
    [
        ("foreground", True),
        ("background job", False),
        ("no controlling terminal", False),
        ("windows", True),
        ("piped", False),
        ("no stdin", False),
        ("no stdout", False),
    ],
)
def test_only_a_foreground_process_on_a_terminal_is_asked(
    monkeypatch: pytest.MonkeyPatch, case: str, asks: bool
) -> None:
    """A read from a background job (`clickhouse-loom-lite &`) would stop it until `fg`.
    pythonw, which the Windows login service runs, starts with neither stream."""

    def foreground_group(fd: int) -> int:
        assert fd == 0 and case != "windows"
        if case == "no controlling terminal":
            raise OSError(25, "Inappropriate ioctl for device")
        return 200 if case == "background job" else 100

    stdin = _Tty()
    if case == "piped":
        monkeypatch.setattr(stdin, "isatty", lambda: False)
    monkeypatch.setattr(lite.sys, "stdin", None if case == "no stdin" else stdin)
    monkeypatch.setattr(lite.sys, "stdout", None if case == "no stdout" else _Tty())
    monkeypatch.setattr(lite, "_WINDOWS", case in ("windows", "no stdin", "no stdout"))
    monkeypatch.setattr(lite.os, "tcgetpgrp", foreground_group, raising=False)
    monkeypatch.setattr(lite.os, "getpgrp", lambda: 100, raising=False)
    assert lite._on_terminal() is asks


@pytest.mark.parametrize("named", ["other.env", ""])
def test_a_settings_file_lite_does_not_own_is_never_written(
    monkeypatch: pytest.MonkeyPatch,
    data: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    named: str,
) -> None:
    other = tmp_path / "other.env"
    other.write_text("LOOM_LLM_PROVIDER=openai\n")
    env = {"LOOM_ENV_FILE": str(other) if named else ""}
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=env, local_llm="ollama")
    assert (started, code) == ([], 2)
    err = capsys.readouterr().err
    assert f"only into {data / lite.SETTINGS_FILE}" in err
    there = "in the file it names" if named else "in Lite's environment"
    assert f"or set these lines {there} and start without the `--local-llm` option:\n" in err
    assert f"  LOOM_LLM_MODEL={MODEL}" in err
    assert other.read_text() == "LOOM_LLM_PROVIDER=openai\n"
    assert not (data / lite.SETTINGS_FILE).exists()
    # Without the flag nobody is asked.
    asked = _on_terminal(monkeypatch, "y")
    _, _, code = _lite(monkeypatch, data, health=[None, _UP], env=env, ollama=True)
    assert code == 0 and asked == [] and not (data / lite.SETTINGS_FILE).exists()
    # The variable asks for a write only while no LLM is chosen: the named file chooses
    # one, and none is read with LOOM_ENV_FILE empty.
    env["LOOM_LOCAL_MODELS"] = "ollama"
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=env)
    assert (len(started), code) == ((2, 0) if named else (0, 2))
    assert other.read_text() == "LOOM_LLM_PROVIDER=openai\n"
    assert not (data / lite.SETTINGS_FILE).exists()
    if not named:
        capsys.readouterr()
        env["LOOM_LLM_PROVIDER"] = "openai"  # chosen in the shell
        started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=env)
        assert (len(started), code) == (2, 0)
    # The note names the file Lite reads, not loom.env, and not the option, which would
    # refuse as well; after the shell's LLM, which wins over every settings file.
    out = capsys.readouterr().out
    where = f"LOOM_ENV_FILE names {other}" if named else "LOOM_ENV_FILE is empty"
    shell = (
        ""
        if named
        else "LOOM_LLM_PROVIDER in Lite's environment wins over every settings file, so the "
        "local-LLM preset would not choose the LLM (unset it); "
    )
    assert (
        f"! LOOM_LOCAL_MODELS=ollama writes nothing: {shell}{where}, and Lite writes the "
        f"local-LLM preset only into {data / lite.SETTINGS_FILE}\n"
    ) in out
    assert "--local-llm" not in out and lite.SETTINGS_FILE + " chooses" not in out
    # With the lines set where the refusal says, the option still refuses, and a start
    # without it serves the local LLM.
    if named:
        other.write_text("".join(f"{k}={v}\n" for k, v in LITE_PRESET.items()))
        env = {"LOOM_ENV_FILE": str(other)}
    else:
        env = {"LOOM_ENV_FILE": "", **LITE_PRESET}
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=env, local_llm="ollama")
    assert (started, code) == ([], 2)
    err = capsys.readouterr().err
    assert f"or set these lines {there} and start without the `--local-llm` option:\n" in err
    # With LOOM_LOCAL_MODELS=ollama, which the SDK sets at every start, it says nothing:
    # the lines it would write are there.
    env["LOOM_LOCAL_MODELS"] = "ollama"
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=env)
    assert (len(started), code) == (2, 0)
    assert "writes nothing" not in capsys.readouterr().out
    read = started[-1].env["LOOM_ENV_FILE"] or None
    loaded = Settings(_env_file=read, storage="chdb")  # type: ignore[call-arg]
    assert (loaded.llm_provider, loaded.llm_model) == ("local", MODEL)
    assert not (data / lite.SETTINGS_FILE).exists()


@pytest.mark.parametrize("served", [False, True], ids=["new", "served"])
def test_the_variable_stops_a_new_directorys_start_whose_named_settings_file_chooses_no_llm(
    monkeypatch: pytest.MonkeyPatch,
    data: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    served: bool,
) -> None:
    """With no LLM chosen the variable asks for a write Lite cannot make: the file
    LOOM_ENV_FILE names is not the directory's, so the start stops and prints the lines.
    A directory Lite has served can hold an LLM saved in Models & keys, so there the
    variable writes nothing and the start goes on, its note naming LOOM_ENV_FILE alone:
    fails when it also gives the served directory's fix, the option, which refuses
    there."""
    if served:
        (data / "metadata").mkdir(parents=True)
    other = tmp_path / "other.env"
    other.write_text("# no LLM chosen here\n")
    env = {"LOOM_ENV_FILE": str(other), "LOOM_LOCAL_MODELS": "ollama"}
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=env)
    printed = capsys.readouterr()
    assert other.read_text() == "# no LLM chosen here\n"
    assert not (data / lite.SETTINGS_FILE).exists()
    if served:
        assert code == 0 and len(started) == 2
        assert (
            f"! LOOM_LOCAL_MODELS=ollama writes nothing: LOOM_ENV_FILE names {other}, and "
            f"Lite writes the local-LLM preset only into {data / lite.SETTINGS_FILE}\n"
        ) in printed.out
        return
    assert (started, code) == ([], 2)
    assert (
        f"✗ LOOM_ENV_FILE names {other}, and Lite writes the local-LLM preset only into "
        f"{data / lite.SETTINGS_FILE}: unset LOOM_ENV_FILE, or set these lines in the file "
        "it names:\n"
    ) in printed.err
    assert f"  LOOM_LLM_MODEL={MODEL}" in printed.err


@pytest.mark.parametrize(
    "spelling", ["relative from another directory", "symlinked parent", "from ~"]
)
def test_loom_env_file_naming_the_directorys_own_loom_env_is_as_if_unset(
    monkeypatch: pytest.MonkeyPatch,
    data: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    spelling: str,
) -> None:
    """Fails when Lite compares LOOM_ENV_FILE's text with the directory's loom.env rather
    than the file each names, resolves a relative one from the data directory rather than
    the working directory the server reads it from, leaves a `~` unexpanded where the
    server's settings expand it, or takes any LOOM_ENV_FILE set as another file: the flag
    would stop the start, and the variable and the question would write nothing."""
    # Two levels down, so the relative spelling names another file from the data directory.
    cwd = tmp_path / "elsewhere" / "deeper"
    cwd.mkdir(parents=True)
    monkeypatch.chdir(cwd)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))

    def named(directory: Path) -> str:
        """`directory`'s loom.env, spelled unlike the path Lite resolves for it."""
        target = directory / lite.SETTINGS_FILE
        if spelling == "relative from another directory":
            return os.path.relpath(target, cwd)
        if spelling == "from ~":
            return f"~/{target.relative_to(tmp_path).as_posix()}"
        link = tmp_path / f"{directory.name}-link"
        try:
            link.symlink_to(directory, target_is_directory=True)
        except (OSError, NotImplementedError) as e:  # Windows without the privilege
            pytest.skip(f"no symlink on this system: {e}")
        return str(link / lite.SETTINGS_FILE)

    # The flag writes the preset into loom.env, and the server reads it there.
    env = {"LOOM_ENV_FILE": named(data)}
    assert env["LOOM_ENV_FILE"] != str(data / lite.SETTINGS_FILE)
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=env, local_llm="ollama")
    assert code == 0 and len(started) == 2
    assert _settings_file(data) == LITE_PRESET
    # The server gets it as given: its settings and its dotenv copy both expand a `~`.
    assert started[-1].env["LOOM_ENV_FILE"] == env["LOOM_ENV_FILE"]
    # The variable writes on a new directory.
    fresh = tmp_path / "variable"
    env = {"LOOM_ENV_FILE": named(fresh), "LOOM_LOCAL_MODELS": "ollama"}
    started, _, code = _lite(monkeypatch, fresh, health=[None, _UP], env=env)
    assert code == 0 and len(started) == 2
    assert _settings_file(fresh) == LITE_PRESET
    # A new directory's start on a terminal is asked.
    asked = _on_terminal(monkeypatch, "y")
    fresh = tmp_path / "asked"
    env = {"LOOM_ENV_FILE": named(fresh)}
    started, _, code = _lite(monkeypatch, fresh, health=[None, _UP], env=env, ollama=True)
    assert code == 0 and len(started) == 2
    assert asked == [local_llm_preset.OFFER.format(model=MODEL)]
    assert _settings_file(fresh) == LITE_PRESET
    printed = capsys.readouterr()
    assert "LOOM_ENV_FILE" not in printed.out + printed.err


def test_a_lite_holding_the_directory_gets_the_preset_and_a_restart_note(
    monkeypatch: pytest.MonkeyPatch, data: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The way a service user takes the preset: beside the running service."""
    data.mkdir()
    (data / "metadata").mkdir()
    (data / "lite.json").write_text(
        json.dumps({"pid": 1, "server_pid": 4242, "url": "http://127.0.0.1:7790"})
    )
    lock = lite._lock(data)  # the service's supervisor
    try:
        started, _, code = _lite(
            monkeypatch, data, health=[{"status": "ok", "instance": "h:4242"}], local_llm="ollama"
        )
    finally:
        assert lock is not None
        os.close(lock)
    assert (started, code) == ([], 0)
    assert _settings_file(data) == LITE_PRESET
    out = capsys.readouterr().out
    assert "already running at http://127.0.0.1:7790" in out
    # The subcommand alone, which every launcher of Lite takes.
    restart = "the `service restart` subcommand restarts the user service"
    assert f"loom.env changed: restart that Lite to read it ({restart})" in out
    assert "`loom" not in out
    # A directory that has served may hold a setup saved in Models & keys, or an
    # Admin → Settings override of a preset key.
    assert local_llm_preset.SAVED_WINS.format(file="loom.env") in out.splitlines()


_RESTART = "loom.env changed: restart that Lite to read it"


def test_a_start_another_holds_without_serving_writes_the_preset_and_exits_1(
    monkeypatch: pytest.MonkeyPatch, data: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    data.mkdir()
    monkeypatch.setattr(lite, "_OTHER_START_S", 0)  # that start serves nothing in the wait
    lock = lite._lock(data)
    try:
        started, _, code = _lite(monkeypatch, data, health=[None], local_llm="ollama")
    finally:
        assert lock is not None
        os.close(lock)
    assert (started, code) == ([], 1)
    assert _settings_file(data) == LITE_PRESET
    printed = capsys.readouterr()
    assert f"✗ another loom lite holds {data} and does not serve it\n" in printed.err
    assert _RESTART in printed.out


def test_a_server_whose_supervisor_is_gone_gets_the_preset_and_a_restart_note(
    monkeypatch: pytest.MonkeyPatch, data: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Nobody holds the lock, and the server lite.json names still answers."""
    data.mkdir()
    (data / "lite.json").write_text(
        json.dumps({"pid": 1, "server_pid": 4242, "url": "http://127.0.0.1:7790"})
    )
    held = lite._held_by_another_start
    lock_taken: list[bool] = []

    def take(
        d: Path, service_stop: Path | None = None, stop_on_stdin_close: bool = False
    ) -> tuple[int | None, str | None]:
        lock_taken.append((answer := held(d, service_stop, stop_on_stdin_close))[0] is not None)
        return answer

    monkeypatch.setattr(lite, "_held_by_another_start", take)
    started, _, code = _lite(
        monkeypatch, data, health=[{"status": "ok", "instance": "h:4242"}], local_llm="ollama"
    )
    assert (started, code, lock_taken) == ([], 0, [True])
    assert _settings_file(data) == LITE_PRESET
    out = capsys.readouterr().out
    assert f"Loom Lite on {data} is already running at http://127.0.0.1:7790\n" in out
    assert _RESTART in out


@pytest.mark.parametrize(
    ("shell", "named"),
    [
        ({"LOOM_LLM_REQUEST_TIMEOUT_S": "60"}, "LOOM_LLM_REQUEST_TIMEOUT_S"),
        ({"LOOM_LLM_MODEL": "llama3.2:3b"}, "LOOM_LLM_MODEL"),
        ({"LOOM_ENTITY_EXTRACT_ENABLED": "true"}, "LOOM_ENTITY_EXTRACT_ENABLED"),
        pytest.param(
            {"loom_local_llm_base_url": "http://127.0.0.1:9/v1"},
            "loom_local_llm_base_url",
            marks=_POSIX_CASE,
        ),
        ({"LOOM_LLM_PROVIDER": " Local"}, None),
        ({"LOOM_ENTITY_EXTRACT_ENABLED": "False"}, None),
        ({"LOOM_MEMORY_CONFLICT_RESOLVER_ENABLED": "0"}, None),
        ({"LOOM_LLM_REQUEST_TIMEOUT_S": "1800.0"}, None),
    ],
    ids=[
        "another timeout",
        "another model",
        "entity tagging on",
        "a lower-case base url",
        "a spelling of its provider",
        "False",
        "0",
        "1800.0",
    ],
)
def test_a_shell_variable_that_shadows_the_preset_is_named(
    monkeypatch: pytest.MonkeyPatch,
    data: Path,
    capsys: pytest.CaptureFixture[str],
    shell: dict[str, str],
    named: str | None,
) -> None:
    """A preset key the shell sets is named, in the spelling found, when the server's
    settings read its value as another than the preset's: fails when the value is
    compared as text, which names a spelling of the preset's own value, or when the name
    is matched in its case, which misses the lower-case base URL. A model the local
    provider runs in place of the preset's is written over, not refused."""
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], env=shell, local_llm="ollama")
    assert code == 0 and len(started) == 2
    assert _settings_file(data) == LITE_PRESET
    out = capsys.readouterr().out.splitlines()
    warned = [line for line in out if "in Lite's environment wins over" in line]
    assert warned == ([f"! {named} in Lite's environment wins over loom.env"] if named else [])


def test_a_symlinked_settings_file_is_edited_where_it_points(
    monkeypatch: pytest.MonkeyPatch, data: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    kept = tmp_path / "dotfiles" / "loom.env"
    kept.parent.mkdir()
    kept.write_bytes(b"# mine\r\nOPENAI_API_KEY=sk-mine\r\nLOOM_LLM_PROVIDER=openai\r\n")
    data.mkdir()
    try:
        (data / lite.SETTINGS_FILE).symlink_to(kept)
    except (OSError, NotImplementedError) as e:  # Windows without the privilege
        pytest.skip(f"no symlink on this system: {e}")
    checked: list[Path] = []
    monkeypatch.setattr(lite, "_check_private", checked.append)
    _lite(monkeypatch, data, health=[None, _UP], local_llm="ollama")
    assert (data / lite.SETTINGS_FILE).is_symlink()
    # On Windows the rewritten file takes the access list of the directory it is in.
    assert set(checked) == {data, kept.parent.resolve()}
    raw = kept.read_bytes()
    assert raw.startswith(b"# mine\r\nOPENAI_API_KEY=sk-mine\r\nLOOM_LLM_PROVIDER=local\r\n")
    assert b"\n" not in raw.replace(b"\r\n", b"")
    assert dotenv_values(kept) == {"OPENAI_API_KEY": "sk-mine", **LITE_PRESET}
    assert f"Written to {kept}, replacing LOOM_LLM_PROVIDER" in capsys.readouterr().out


@pytest.mark.parametrize("case", ["not utf-8", "a directory"])
def test_a_settings_file_lite_cannot_read_stops_the_start(
    monkeypatch: pytest.MonkeyPatch, data: Path, capsys: pytest.CaptureFixture[str], case: str
) -> None:
    data.mkdir()
    target = data / lite.SETTINGS_FILE
    if case == "a directory":
        target.mkdir()  # the settings skip it; opening it fails
    else:
        target.write_bytes(b"# caf\xe9\n")
        # Lite's settings read the file as UTF-8 too and would stop first: these bytes
        # stand for a file rewritten after that read.
        monkeypatch.setattr(
            lite,
            "_settings",
            lambda args: Settings(_env_file=None, storage="chdb", chdb_path=str(data)),  # type: ignore[call-arg]
        )
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], local_llm="ollama")
    assert (started, code) == ([], 2)
    err = capsys.readouterr().err
    assert err.startswith(f"✗ cannot read {target.resolve()}: ")
    if case == "a directory":
        assert target.is_dir() and not any(target.iterdir())
    else:
        assert target.read_bytes() == b"# caf\xe9\n"


def test_a_settings_file_lite_cannot_write_stops_the_start(
    monkeypatch: pytest.MonkeyPatch, data: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    data.mkdir()
    target = data / lite.SETTINGS_FILE
    target.write_text("OPENAI_API_KEY=sk-mine\n")

    def refused(path: Path, text: str, *, newline: str | None = None) -> Path:
        raise PermissionError(13, "Permission denied", str(path))

    monkeypatch.setattr(lite, "write_private", refused)
    started, _, code = _lite(monkeypatch, data, health=[None, _UP], local_llm="ollama")
    assert (started, code) == ([], 2)
    path = target.resolve()
    out, err = capsys.readouterr()
    # The error names the path as its repr, a Windows path's backslashes doubled.
    assert err == f"✗ cannot write {path}: [Errno 13] Permission denied: {str(path)!r}\n"
    assert local_llm_preset.CHOSEN.format(model=MODEL) not in out
    assert target.read_text() == "OPENAI_API_KEY=sk-mine\n"


def _reports(monkeypatch: pytest.MonkeyPatch, status: dict[str, str] | None) -> list[str]:
    """The Lite server at LITE_URL reporting `status` as its model setup
    (`GET /v1/admin/models`; None: no answer); the addresses the banner asks."""
    import urllib.request

    from server.insights.api.models_provider_setup import ProviderSetupStatus

    assert set(status or ()) <= set(ProviderSetupStatus.model_fields)
    asked: list[str] = []

    def urlopen(url: Any, timeout: float) -> Any:
        asked.append(getattr(url, "full_url", url))  # a Request, or the address
        if status is None:
            raise ConnectionRefusedError
        return io.BytesIO(json.dumps(status).encode())

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    return asked


def test_the_banner_says_whether_the_server_serves_the_model_jobs_model(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The jobs' line probes the root the server says they call: a setup saved in Models
    & keys changes their model and root, and these settings do not. With no answer it is
    left out."""
    live = Settings(storage="chdb", assistant_enabled=False)  # type: ignore[call-arg]
    root = "http://localhost:11434/v1"
    listed: dict[str, set[str] | None] = {root: {MODEL}}
    probed: list[str] = []
    monkeypatch.setattr(
        lite.local_llm_preset,
        "served_models",
        lambda base_url: probed.append(base_url) or listed.get(base_url),
    )
    environment = {"llm_provider": "local", "llm_source": "environment", "llm_base_url": root}
    asked = _reports(monkeypatch, environment)
    health = {"llm_provider": "local", "llm_model": MODEL}
    assert lite._local_models(live, health, LITE_URL) == [
        "",
        f"  The model jobs run {MODEL} at {root}",
    ]
    assert asked == [f"{LITE_URL}/v1/admin/models"]
    listed[root] = set()
    said = lite._local_models(live, health, LITE_URL)[1]
    assert f"which {root} does not serve: ollama pull {MODEL}" in said
    listed[root] = None
    assert "install Ollama" in lite._local_models(live, health, LITE_URL)[1]
    hosted = {"llm_provider": "openai", "llm_model": "gpt-6-luna"}
    assert lite._local_models(live, hosted, LITE_URL) == []
    # A local server saved in Models & keys, with no Ollama: the jobs call that server,
    # and Ask AI keeps the live base URL. Each is probed once.
    other_root = "http://127.0.0.1:8080/v1"
    listed[other_root] = {"gemma3"}
    _reports(
        monkeypatch,
        {"llm_provider": "local", "llm_source": "dashboard", "llm_base_url": other_root},
    )
    jobs = {"llm_provider": "local", "llm_model": "gemma3"}
    assert lite._local_models(live, jobs, LITE_URL) == [
        "",
        f"  The model jobs run gemma3 at {other_root}",
    ]
    ask = {"assistant_enabled": True, "assistant_provider": "local", "assistant_model": MODEL}
    probed.clear()
    lines = lite._local_models(live.model_copy(update=ask), jobs, LITE_URL)
    assert lines[1].startswith(f"! Ask AI runs {MODEL} on a local model server, and none")
    assert lines[2:] == [f"  The model jobs run gemma3 at {other_root}"]
    assert probed == [root, other_root]
    # An environment root the server reports, which these settings do not hold: the jobs
    # call the server's.
    _reports(
        monkeypatch,
        {"llm_provider": "local", "llm_source": "environment", "llm_base_url": other_root},
    )
    probed.clear()
    assert lite._local_models(live, jobs, LITE_URL) == [
        "",
        f"  The model jobs run gemma3 at {other_root}",
    ]
    assert probed == [other_root]
    # The server does not say, or says the jobs run no local provider.
    asked = _reports(monkeypatch, None)
    assert lite._local_models(live, jobs, LITE_URL) == [] and len(asked) == 1
    _reports(monkeypatch, {"llm_provider": "openai", "llm_source": "environment"})
    assert lite._local_models(live, jobs, LITE_URL) == []


def test_the_banner_names_the_model_servers_only_with_sign_in_off(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Ask AI's base URL, model and provider are live settings, and a setup saved in Models
    & keys moves the jobs' model and root, none of which this start's settings follow.
    With sign-in on the start holds no token to read them from the server it started, so
    neither line prints, and nothing is asked or probed. With sign-in off, a line the
    server does not answer for is left out, its root not probed."""
    import urllib.error
    import urllib.request
    from email.message import Message

    probed: list[str] = []
    monkeypatch.setattr(
        lite.local_llm_preset,
        "served_models",
        lambda base_url: probed.append(base_url) or {MODEL, "qwen3:8b"},
    )
    root = "http://localhost:11434/v1"
    environment = {"llm_provider": "local", "llm_source": "environment", "llm_base_url": root}
    asked = _reports(monkeypatch, environment)
    settings = Settings(  # type: ignore[call-arg]
        storage="chdb",
        assistant_enabled=True,
        assistant_provider="local",
        assistant_model="qwen3:8b",
        local_llm_base_url=root,
        chdb_path=str(tmp_path / "lite"),
    )
    health = {"llm_provider": "local", "llm_model": MODEL, "build_commit": "x"}
    lite._banner(settings, LITE_URL, health)
    out = capsys.readouterr().out
    assert f"  Ask AI runs qwen3:8b at {root}\n" in out
    assert f"  The model jobs run {MODEL} at {root}\n" in out
    assert f"{LITE_URL}/v1/admin/models" in asked and probed == [root]
    # A model change in progress: settings.list answers 503 and `/v1/admin/models` is let
    # through. This start's base URL is not the one Admin → Settings holds.
    report = dict(environment)

    def held(request: Any, timeout: float) -> Any:
        if isinstance(request, urllib.request.Request):  # settings.list
            raise urllib.error.HTTPError(request.full_url, 503, "Unavailable", Message(), None)
        return io.BytesIO(json.dumps(report).encode())

    monkeypatch.setattr(urllib.request, "urlopen", held)
    probed.clear()
    start = settings.model_copy(update={"local_llm_base_url": "http://127.0.0.1:8080/v1"})
    lite._banner(start, LITE_URL, health)
    out = capsys.readouterr().out
    assert "Ask AI runs" not in out and f"  The model jobs run {MODEL} at {root}\n" in out
    assert probed == [root]
    # The report leaves out a credentialed environment root, and the live one is unknown.
    report["llm_base_url"] = ""
    probed.clear()
    lite._banner(start, LITE_URL, health)
    out = capsys.readouterr().out
    assert "Ask AI runs" not in out and "The model jobs" not in out and probed == []
    asked = _reports(monkeypatch, environment)
    monkeypatch.setattr(Settings, "auth_actually_required", lambda self: True)
    lite._banner(settings, LITE_URL, health)
    out = capsys.readouterr().out
    assert "Ask AI runs" not in out and "The model jobs" not in out
    assert asked == [] and probed == []


def test_the_banner_prints_no_credential_a_base_url_carries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    probed: list[str] = []
    monkeypatch.setattr(
        lite.local_llm_preset, "served_models", lambda base_url: probed.append(base_url) or None
    )
    url = "http://user:s3cret@gateway.example.com/v1"
    live = Settings(  # type: ignore[call-arg]
        storage="chdb",
        assistant_enabled=True,
        assistant_provider="local",
        assistant_model="qwen3:8b",
        local_llm_base_url=url,
    )
    # The server's report leaves out an environment root that carries a credential.
    _reports(
        monkeypatch, {"llm_provider": "local", "llm_source": "environment", "llm_base_url": ""}
    )
    lines = lite._local_models(live, {"llm_provider": "local", "llm_model": MODEL}, LITE_URL)
    assert len(lines) == 3 and not any("s3cret" in line or "user:" in line for line in lines)
    assert all("none answers at http://gateway.example.com/v1:" in line for line in lines[1:])
    # One probe for both lines, which gets the credential and sends it as a header, as
    # the server does (test_the_probe_sends_a_base_urls_credential_as_the_server_does).
    assert probed == [url]


def test_the_banner_probes_with_the_credential_this_start_holds_where_the_server_masks_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """With sign-in off the banner reads Ask AI's live settings from the server, which lists
    a base URL's credential as `***`, and the server's report of the jobs' root leaves out
    one that carries a credential. Fails when the probe gets the masked value, which the
    gateway refuses, so both lines would say no server answers; or when a masked value
    other than this start's, whose credential this start does not know, is probed."""
    import urllib.request

    from server.core import settings_overrides
    from server.settings import settings as served

    basic = f"Basic {base64.b64encode(b'user:s3cret').decode()}"
    sent: list[str | None] = []

    class Gateway(_ModelServer):
        models = ["qwen3:8b", "gemma3"]

        def do_GET(self) -> None:
            sent.append(self.headers["Authorization"])
            if self.headers["Authorization"] != basic:
                self.send_error(401)
                return
            super().do_GET()

    def urlopen(url: Any, timeout: float) -> Any:
        """The Lite server: its settings as `/v1/admin/settings.list` lists them, and its
        model setup with the environment's credentialed root left out."""
        if isinstance(url, urllib.request.Request):
            listed = settings_overrides.rows(prefix=json.loads(url.data)["prefix"])
            return io.BytesIO(json.dumps({"settings": listed}).encode())
        status = {"llm_provider": "local", "llm_source": "environment", "llm_base_url": ""}
        return io.BytesIO(json.dumps(status).encode())

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    health = {"llm_provider": "local", "llm_model": "gemma3", "build_commit": "x"}
    ask = {"assistant_provider": "local", "assistant_model": "qwen3:8b"}
    with _serving(Gateway) as server:
        host = f"127.0.0.1:{server.server_address[1]}"
        url = f"http://user:s3cret@{host}/v1"
        for name, value in {**ask, "local_llm_base_url": url}.items():
            monkeypatch.setattr(served, name, value)
        start = Settings(  # type: ignore[call-arg]
            storage="chdb", assistant_enabled=True, chdb_path=str(tmp_path / "lite"), **ask
        )
        start = start.model_copy(update={"local_llm_base_url": url})
        assert settings_overrides.row("local_llm_base_url")["value"] == f"http://***@{host}/v1"
        lite._banner(start, LITE_URL, health)
        out = capsys.readouterr().out
        assert f"  Ask AI runs qwen3:8b at http://{host}/v1\n" in out
        assert f"  The model jobs run gemma3 at http://{host}/v1\n" in out
        assert sent == [basic] and "s3cret" not in out
        # The server holds another credentialed root than this start read: neither line.
        monkeypatch.setattr(served, "local_llm_base_url", f"http://u:p@{host}/gateway/v1")
        sent.clear()
        lite._banner(start, LITE_URL, health)
        out = capsys.readouterr().out
        assert sent == [] and "Ask AI runs" not in out and "The model jobs" not in out


def test_the_flag_reaches_the_start(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    seen: list[str | None] = []
    monkeypatch.setattr(lite, "run", lambda args: seen.append(args.local_llm) or 0)
    assert app.main(["lite", "--path", str(tmp_path / "lite"), "--local-llm", "ollama"]) == 0
    assert app.main(["lite", "--path", str(tmp_path / "lite")]) == 0
    assert seen == ["ollama", None]
    with pytest.raises(SystemExit) as refused:
        app.main(["lite", "--local-llm", "llama"])
    assert refused.value.code == 2


def test_a_directory_lite_refuses_as_shared_gets_no_preset(
    monkeypatch: pytest.MonkeyPatch, data: Path
) -> None:
    """On Windows the rewritten file takes the directory's access list."""

    def shared(directory: Path) -> None:
        raise SystemExit(f"Use a private Loom Lite directory. Check who can access {directory}.")

    monkeypatch.setattr(lite, "_check_private", shared)
    with pytest.raises(SystemExit, match="private Loom Lite directory"):
        _lite(monkeypatch, data, health=[None, _UP], local_llm="ollama")
    assert not (data / lite.SETTINGS_FILE).exists()
