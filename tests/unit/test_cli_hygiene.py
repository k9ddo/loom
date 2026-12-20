"""The CLI accepts the flags its help advertises, and warns on
the dev secret.

- `loom migrate --status` (and --dry-run/--strict/--target/--migrations-dir)
  reaches `server.core.schema.migrate.main` with exactly those flags; an
  argparse.REMAINDER positional would reject any leading `--flag`.
- `loom mint-token` prints a stderr warning when the signing secret is the
  checked-in dev default and auth is on; stdout stays the bare token.
- `loom doctor` grades that state WARN (exit 0), not PASS; an empty secret
  is still FAIL.
"""

from __future__ import annotations

import argparse
import asyncio
import re
from collections.abc import Callable
from datetime import datetime
from typing import Any

import jwt as pyjwt
import pytest

import server.cli as cli
from server.auth import keyring
from server.cli import access, doctor, serve
from server.core.secrets_at_rest import seal
from server.settings import DEV_JWT_SECRET, settings
from tests.unit.test_cli_doctor import _passing_httpx_client


@pytest.fixture
def forwarded(monkeypatch: pytest.MonkeyPatch) -> list[list[str]]:
    calls: list[list[str]] = []

    def fake_main(argv: list[str] | None = None, **kwargs: object) -> int:
        calls.append(list(argv or []))
        return 0

    monkeypatch.setattr("server.core.schema.migrate.main", fake_main)
    return calls


@pytest.mark.parametrize(
    ("cli_argv", "expected"),
    [
        (["migrate", "--status"], ["--status"]),
        (["migrate", "--dry-run", "--strict"], ["--dry-run", "--strict"]),
        (["migrate", "--target", "14"], ["--target", "14"]),
        (
            ["migrate", "--status", "--migrations-dir", "x/y"],
            ["--status", "--migrations-dir", "x/y"],
        ),
        (["migrate"], []),
    ],
)
def test_migrate_forwards_the_flags_its_help_advertises(
    forwarded: list[list[str]], cli_argv: list[str], expected: list[str]
) -> None:
    assert cli.main(cli_argv) == 0
    assert forwarded == [expected]


def test_migrate_rejects_a_flag_the_runner_does_not_have(forwarded: list[list[str]]) -> None:
    with pytest.raises(SystemExit) as exc:
        cli.main(["migrate", "--bogus"])
    assert exc.value.code == 2
    assert forwarded == []


def test_migrate_forwarded_argv_parses_in_the_runner(tmp_path) -> None:
    """Drift guard: every flag `loom migrate` mirrors is one `server.core.schema.migrate`
    accepts — its parser must get past argparse (a missing dir is the first
    check after parsing, exit 2 with the ✗ line, not an argparse error)."""
    from server.core.schema.migrate import main as migrate_main

    ns = argparse.Namespace(
        status=True,
        dry_run=True,
        strict=True,
        target=14,
        migrations_dir=str(tmp_path / "missing"),
    )
    argv = serve._migrate_argv(ns)
    assert argv == [
        "--status",
        "--dry-run",
        "--strict",
        "--target",
        "14",
        "--migrations-dir",
        str(tmp_path / "missing"),
    ]
    assert migrate_main(argv) == 2


# ---- mint-token / doctor: the dev secret -----------------------------------

_MINT = ["mint-token", "--subject", "a@x", "--org", "o", "--namespaces", "n"]


class _Keyring:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        assert "loom.signing_keys" in sql
        return self.rows


def _keyring_rows(monkeypatch: pytest.MonkeyPatch, rows: list[dict[str, Any]]) -> None:
    """`loom mint-token` reads this keyring instead of ClickHouse."""
    monkeypatch.setattr(
        access, "run_connected", lambda run, **_declared: asyncio.run(run(_Keyring(rows)))
    )
    monkeypatch.setattr(keyring, "_view", keyring._View())


def _auth_on_with(monkeypatch: pytest.MonkeyPatch, secret: str) -> None:
    monkeypatch.setattr(settings, "jwt_secret", secret)
    _keyring_rows(monkeypatch, [])
    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(settings, "identity_provider", "gateway")


def test_mint_token_warns_on_stderr_when_dev_secret_and_auth_on(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _auth_on_with(monkeypatch, DEV_JWT_SECRET)
    assert cli.main(_MINT) == 0
    out, err = capsys.readouterr()
    assert "WARNING" in err and "LOOM_JWT_SECRET is the dev default" in err
    assert out.count("\n") == 1 and "WARNING" not in out  # stdout is still the bare token


def test_mint_token_silent_with_a_real_secret(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _auth_on_with(monkeypatch, "a-real-secret-that-is-not-the-default")
    assert cli.main(_MINT) == 0
    assert capsys.readouterr().err == ""


def test_mint_token_silent_in_single_user_mode(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """No bearer is checked in single-user mode, so the secret's strength is
    moot — the warning would be noise on every dev box."""
    _auth_on_with(monkeypatch, DEV_JWT_SECRET)
    monkeypatch.setattr(settings, "identity_provider", "single-user")
    assert cli.main(_MINT) == 0
    assert capsys.readouterr().err == ""


def test_mint_token_signs_with_the_keyring_it_reads(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _auth_on_with(monkeypatch, "a-real-secret-that-is-not-the-default")
    row = {
        "kid": "k1",
        "algorithm": "HS256",
        "sealed_key": seal("signing_key", "k" * 40),
        "public_pem": "",
        "activate_at": datetime(2026, 1, 1),
        "retired": False,
    }
    _keyring_rows(monkeypatch, [row])
    assert cli.main(_MINT) == 0
    token = capsys.readouterr().out.strip()
    assert pyjwt.get_unverified_header(token)["kid"] == "k1"
    pyjwt.decode(token, "k" * 40, algorithms=["HS256"], audience=settings.jwt_audience)


def test_an_offline_native_mint_refuses_without_enrollment(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _auth_on_with(monkeypatch, "a-real-secret-that-is-not-the-default")

    def _unreachable(run: Any, **_declared: object) -> None:
        raise ConnectionError("no clickhouse")

    monkeypatch.setattr(access, "run_connected", _unreachable)
    assert cli.main(_MINT) == 1
    out, err = capsys.readouterr()
    assert out == "" and "enrolled scope" in err


def _reachable_clickhouse(monkeypatch: pytest.MonkeyPatch) -> None:
    """ClickHouse answers the doctor's HTTP probes; its session-search, outbound-host and
    capped-source reads, made with the server's client, report nothing."""
    monkeypatch.setattr(settings, "ch_host", "ch.example.com")
    monkeypatch.setattr(settings, "ch_port", 8443)
    monkeypatch.setattr("httpx.Client", _passing_httpx_client)
    monkeypatch.setattr(doctor, "_doctor_session_search_checks", lambda: [])
    monkeypatch.setattr(doctor, "_doctor_egress", lambda: ((), False))
    capped = ("sources_capped", doctor.PASS, "no mirrored source's bound is above the cap")
    monkeypatch.setattr(doctor, "_doctor_sources_capped_check", lambda: capped)


def _doctor(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> tuple[int, str]:
    _reachable_clickhouse(monkeypatch)
    rc = doctor._cmd_doctor(argparse.Namespace())
    return rc, capsys.readouterr().out


def test_doctor_grades_the_dev_secret_warn_not_pass(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _auth_on_with(monkeypatch, DEV_JWT_SECRET)
    rc, out = _doctor(monkeypatch, capsys)
    assert rc == 0  # a warning does not fail the boot preflight
    assert "[WARN]  jwt_secret" in out and "[PASS]  jwt_secret" not in out
    assert "dev default" in out and "LOOM_JWT_SECRET" in out
    # The count and the other warnings vary with the tree (the live provider
    # check, the problem list); the dev secret must be among the warnings.
    assert re.search(r"All \d+ checks passed\. \(\d+ warning\(s\): [^)]*jwt_secret", out), out


def test_doctor_passes_a_real_secret_and_fails_an_empty_one(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _auth_on_with(monkeypatch, "a-real-secret")
    rc, out = _doctor(monkeypatch, capsys)
    # Other warnings may exist (the problem list on a fake stack);
    # the secret must not be among them.
    assert rc == 0 and "[PASS]  jwt_secret" in out
    assert not re.search(r"warning\(s\): [^)]*jwt_secret", out), out
    _auth_on_with(monkeypatch, "")
    rc, out = _doctor(monkeypatch, capsys)
    assert rc == 1 and "[FAIL]  jwt_secret" in out


def test_report_body_carries_the_warn_grade(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.cli.doctor import _build_report_body

    _auth_on_with(monkeypatch, DEV_JWT_SECRET)
    _reachable_clickhouse(monkeypatch)
    body = _build_report_body()
    assert "[WARN]  jwt_secret" in body
    assert DEV_JWT_SECRET not in body.replace(f"({DEV_JWT_SECRET!r})", "")  # only in the hint


def test_no_pid_files_are_tracked() -> None:
    import subprocess
    from pathlib import Path

    root = Path(cli.__file__).resolve().parents[2]
    tracked = subprocess.run(
        ["git", "-C", str(root), "ls-files", "*.pid"], capture_output=True, text=True
    )
    if tracked.returncode != 0:
        pytest.skip("not a git checkout")
    assert tracked.stdout.strip() == ""
    assert "*.pid" in (root / ".gitignore").read_text().splitlines()


@pytest.mark.parametrize(
    ("ns", "tag"),
    [
        (argparse.Namespace(cmd="rechunk"), "cli.rechunk"),
        (argparse.Namespace(cmd="code", code_cmd="stats"), "cli.code.stats"),
        (argparse.Namespace(cmd="config", subcommand="get"), "cli.config.get"),
        (argparse.Namespace(cmd="decisions", subcommand="extract"), "cli.decisions.extract"),
    ],
)
def test_dispatch_tags_every_clickhouse_query_with_the_command(
    ns: argparse.Namespace, tag: str
) -> None:
    import asyncio

    from server.cli.dispatch import _dispatch
    from server.core.ch import current_query_tag

    seen: list[str] = []

    async def _query() -> None:
        seen.append(current_query_tag())

    def _func(_: argparse.Namespace) -> int:
        asyncio.run(_query())
        return 0

    ns.func = _func
    assert _dispatch(ns) == 0
    assert seen == [tag]
    assert current_query_tag() == ""


def test_serve_runs_with_no_command_context_bound() -> None:
    """The server's writes and reads bind their own actor, class and tag; a
    process-wide `process:cli:serve` would outrank every worker's fallback."""
    from server.cli.dispatch import _dispatch
    from server.core.ch import current_query_tag
    from server.memory.app.provenance import writer_actor
    from server.observability.traffic_class import current_traffic_class

    seen: list[tuple[str, str, str]] = []

    def _serve(_: argparse.Namespace) -> int:
        seen.append(
            (writer_actor(fallback="process:worker"), current_traffic_class(), current_query_tag())
        )
        return 0

    assert _dispatch(argparse.Namespace(cmd="serve", func=_serve)) == 0
    assert seen == [("process:worker", "", "")]


def test_a_command_refused_for_another_deployment_prints_one_line_and_exits_2(
    capsys: pytest.CaptureFixture[str],
) -> None:
    from server.cli.dispatch import _dispatch
    from server.core.pg import AuthorityMismatch

    def _func(_: argparse.Namespace) -> int:
        raise AuthorityMismatch("this deployment's memory authority is postgres")

    assert _dispatch(argparse.Namespace(cmd="decisions", func=_func)) == 2
    assert capsys.readouterr().err.strip().splitlines() == [
        "✗ this deployment's memory authority is postgres"
    ]


def test_an_embedding_command_without_the_embedders_key_prints_one_line_and_exits_2(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """`loom reembed`, `loom code backfill --embed` and the rest refuse as the server does:
    the key and the keyless choices, not a traceback."""
    from server.cli.dispatch import _dispatch
    from server.embedding import embedder

    monkeypatch.setattr(settings, "embedding_provider", "")
    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.setattr(embedder.gateway, "keyless", lambda: False)
    embedder.reset()

    def _func(_: argparse.Namespace) -> int:
        embedder.get_embedder()
        return 0

    assert _dispatch(argparse.Namespace(cmd="reembed", func=_func)) == 2
    (line,) = capsys.readouterr().err.strip().splitlines()
    assert line.startswith(
        "✗ LOOM_EMBEDDING_MODEL=text-embedding-3-large needs OPENAI_API_KEY, which is not set."
    )
    assert "LOOM_EMBEDDING_MODEL=local" in line


def _stub_loom_reembed(monkeypatch: pytest.MonkeyPatch, load: Callable[[], None]) -> None:
    """Let the real `loom reembed`, from the CLI's entry, reach its embedder with
    ClickHouse, the `.env` load and the admission check stubbed, so no store and no network
    are reached. `load` stands for the saved model configuration's load; a row read fails
    the test, as none is read without an embedder."""
    from collections.abc import AsyncIterator
    from contextlib import asynccontextmanager

    from server.cli import _ch
    from server.cli import app as cli_app
    from server.embedding import embedder
    from server.insights.app import provider_command
    from server.memory.app import reembed

    @asynccontextmanager
    async def loaded() -> AsyncIterator[None]:
        load()
        yield

    async def nothing(*_: object, **__: object) -> None:
        return None

    async def read(*_: object, **__: object) -> int:
        raise AssertionError("no row is read without an embedder")

    monkeypatch.setattr(cli_app, "_load_dotenv_like_the_container", lambda: None)
    monkeypatch.setattr("server.core.ch.get_client", lambda: object())
    monkeypatch.setattr(_ch, "connect_verified", nothing)
    monkeypatch.setattr(_ch, "check_acceptance", nothing)
    monkeypatch.setattr(_ch, "disconnect", nothing)
    monkeypatch.setattr(provider_command, "model_command", loaded)
    monkeypatch.setattr(reembed, "reembed_all", read)
    monkeypatch.setattr(settings, "embedding_provider", "")
    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    monkeypatch.setattr(embedder.gateway, "keyless", lambda: False)
    embedder.reset()


def test_loom_reembed_without_the_embedders_key_prints_one_line_and_exits_2(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The real `loom reembed` builds its embedder once connected and the saved model
    configuration loaded: without the key it exits 2 with the refusal, before any row is
    read."""
    from server.cli import app as cli_app

    _stub_loom_reembed(monkeypatch, lambda: None)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)

    assert cli_app.main(["reembed", "--org", "acme"]) == 2
    captured = capsys.readouterr()
    (line,) = captured.err.strip().splitlines()
    assert line.startswith(
        "✗ LOOM_EMBEDDING_MODEL=text-embedding-3-large needs OPENAI_API_KEY, which is not set."
    )
    assert "target embedder" not in captured.out


@pytest.mark.parametrize("llm", [True, False], ids=["with-llm", "embedding-only"])
def test_loom_reembed_names_a_saved_configuration_that_saves_its_key_empty(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    apply_saved_configuration: Callable[..., None],
    llm: bool,
) -> None:
    """Where the loaded configuration saved in Settings → Models & keys, with an LLM or
    without one, saves the embedder's key empty, the environment's key does not replace
    it: `loom reembed` exits 2 naming that configuration, with the fix `loom doctor`
    prints, never "set it in the server's environment". Fails with the refusal worded as
    if the environment had set the served embedder."""
    from server.cli import app as cli_app

    def load() -> None:
        apply_saved_configuration(
            {"provider": "openai", "model": "text-embedding-3-large", "dimensions": 3072},
            {"openai": ""},
            llm=llm,
        )

    _stub_loom_reembed(monkeypatch, load)
    monkeypatch.setenv("OPENAI_API_KEY", "sk-env-not-real")

    assert cli_app.main(["reembed", "--org", "acme"]) == 2
    captured = capsys.readouterr()
    (line,) = captured.err.strip().splitlines()
    assert line.startswith(
        "✗ The configuration saved in Settings → Models & keys serves text-embedding-3-large, "
        "which needs OPENAI_API_KEY, and that configuration saves an empty OPENAI_API_KEY"
    )
    assert "keyless inference gateway" in line
    assert "LOOM_EMBEDDING_MODEL=" not in line and "which is not set" not in line
    assert "target embedder" not in captured.out


def _unfinished(*_: object, **_declared: object) -> int:
    from server.core.retirement import UNFINISHED

    error = TimeoutError()
    error.add_note(UNFINISHED)
    raise error


@pytest.mark.parametrize("proof", ["", "a host proof"])
def test_a_shutdown_failure_after_the_work_prints_one_line_and_exits_1(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], proof: str
) -> None:
    from server.cli.dispatch import _dispatch
    from server.core.provider_process import process_identity
    from server.insights.app import provider_command

    monkeypatch.setattr(provider_command, "participant_proof", lambda: proof)
    assert _dispatch(argparse.Namespace(cmd="decisions", func=_unfinished)) == 1
    me = process_identity()
    remedy = (
        f"retire it with `loom participant retire --participant {me}` on this host"
        if proof
        else "no command can retire it: this host gives no process identity"
    )
    assert capsys.readouterr().err.strip().splitlines() == [
        "✗ the command returned, but its shutdown did not complete (TimeoutError): "
        f"a deferred write may not have landed, and a provider change waits for participant {me}; "
        f"{remedy}"
    ]


_FEED = ["tracker-feed", "sync", "--org", "o", "--writer-user", "w", "--source", "s", "--repo", "r"]


@pytest.mark.parametrize(
    ("run", "argv"),
    [
        ("server.cli.access.run_connected", _MINT),
        ("server.cli.access.run_connected", ["revoke-token", "--jti", "j", "--reason", "leaked"]),
        ("server.cli.ch_setup.run_connected", ["ch-setup", "--apply-analyst-sql"]),
        ("server.cli.tracker_feed._run", _FEED),
    ],
)
def test_a_command_with_its_own_error_line_still_prints_a_failed_shutdown(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], run: str, argv: list[str]
) -> None:
    _auth_on_with(monkeypatch, "a-real-secret-that-is-not-the-default")
    monkeypatch.setattr(run, _unfinished)
    assert cli.main(argv) == 1
    err = capsys.readouterr().err.strip()
    assert err.startswith("✗ the command returned, but its shutdown did not complete")


def test_ch_setups_analyst_step_passes_a_failed_shutdown_on(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from server.cli import ch_setup

    monkeypatch.setattr(ch_setup, "run_connected", _unfinished)
    with pytest.raises(TimeoutError):
        ch_setup._write_analyst()
    assert "not written" not in capsys.readouterr().out


def test_any_other_command_error_keeps_its_traceback() -> None:
    from server.cli.dispatch import _dispatch

    def _func(_: argparse.Namespace) -> int:
        raise TimeoutError("the command's own deadline")

    with pytest.raises(TimeoutError, match="the command's own deadline"):
        _dispatch(argparse.Namespace(cmd="decisions", func=_func))


def test_a_platform_admin_mint_for_another_deployment_is_refused_as_such(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Not as a fleet state that could not be read: the refusal names the configuration."""
    from server.cli import access
    from server.core.pg import AuthorityMismatch

    def _refuse(_run: object, **_declared: object) -> bool:
        raise AuthorityMismatch("this deployment's memory authority is postgres")

    monkeypatch.setattr(access, "run_connected", _refuse)
    parser = argparse.ArgumentParser()
    access._add_mint_token_parser(parser.add_subparsers())
    args = parser.parse_args(
        ["mint-token", "--subject", "sa:test", "--org", "o", "--platform-admin", "--ttl-days", "1"]
    )
    with pytest.raises(AuthorityMismatch):
        access._cmd_mint_token(args)


@pytest.mark.parametrize(
    ("subject", "hint"),
    [
        ("agent:coder", "    an agent's token is a service account's: --subject sa:coder\n"),
        ("Agent:coder", "    an agent's token is a service account's: --subject sa:coder\n"),
        ("agent:", ""),
        ("group:eng", ""),
    ],
)
def test_a_mint_for_an_agent_principal_names_the_service_account_subject(
    capsys: pytest.CaptureFixture[str], subject: str, hint: str
) -> None:
    """Fails when `--subject agent:<name>` is refused without the `sa:<name>` an agent's
    token carries, or when a subject with no such spelling is given one."""
    from server.cli import access
    from server.core.principals import RESERVED_SUBJECT

    parser = argparse.ArgumentParser()
    access._add_mint_token_parser(parser.add_subparsers())
    args = parser.parse_args(["mint-token", "--subject", subject, "--org", "o"])
    assert access._cmd_mint_token(args) == 2
    assert capsys.readouterr().err == f"  ✗ {RESERVED_SUBJECT}: {subject!r}\n{hint}"


def test_an_operator_command_with_no_clickhouse_says_so_in_one_line(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `loom settings list` with no ClickHouse at the configured address
    prints the driver's traceback in place of one line that names the address and the
    settings that set it."""
    from server.core import ch

    class _Unreachable:
        connected = False

        async def connect(self) -> None:
            raise OSError("Connect call failed ('127.0.0.1', 8123)")

    monkeypatch.setattr(ch, "get_client", _Unreachable)
    monkeypatch.setattr(settings, "ch_host", "127.0.0.1")
    monkeypatch.setattr(settings, "ch_port", 8123)
    with pytest.raises(SystemExit) as refused:
        cli.main(["settings", "list"])
    # The interpreter prints a text exit code on standard error and exits 1.
    assert refused.value.code == (
        "  ✗ could not connect to ClickHouse at 127.0.0.1:8123 (Connect call failed "
        "('127.0.0.1', 8123)): run this where the deployment's LOOM_CH_* settings are set"
    )
    assert capsys.readouterr().err == ""


def test_a_revocation_for_another_deployment_is_refused_as_such(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The one-line refusal and exit 2, not "revocation not recorded"."""
    from server.cli import access, main
    from server.core.pg import AuthorityMismatch

    def _refuse(_run: object, **_declared: object) -> int:
        raise AuthorityMismatch("this deployment's memory authority is postgres")

    monkeypatch.setattr(access, "run_connected", _refuse)
    assert main(["revoke-token", "--jti", "j", "--reason", "leaked"]) == 2
    assert "memory authority is postgres" in capsys.readouterr().err
