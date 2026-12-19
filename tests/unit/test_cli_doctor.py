"""Tests for `loom doctor` (server/cli/doctor.py _cmd_doctor).

The doctor's live checks: Python version, settings load, JWT secret,
ClickHouse reachability and LLM provider resolution.
Each check runs independently — a failure on one doesn't abort the
report. Exit code 0 iff every check passed.
"""

from __future__ import annotations

import argparse
import json
import re
from collections.abc import Callable
from typing import Any

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError


def test_a_failing_code_tier_is_a_doctor_problem(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.cli import doctor

    row = {
        "org": "o",
        "namespace": "code-x",
        "tier": "clang",
        "kind": "credential",
        "reason": "no credential",
        "repo": "o/x",
        "branch": "main",
        "error": "fatal: could not read Username",
        "restricted": True,  # the host's own view names it all the same
        "since": "2026-01-01T00:00:00+00:00",
        "failed_passes": 4,
        "lag_commits": 12,
        "fix": "Set the token.",
        "severity": "warn",
    }
    monkeypatch.setattr(doctor, "_doctor_tier_failures", lambda: (row,))
    lines = doctor._problem_checks(doctor._doctor_problems())
    name, grade, detail = next(line for line in lines if line[0] == "problem:code_tier_failing")
    assert grade == doctor.WARN
    # the operator's view names the entry and its error
    assert (
        "o/x@main (o/code-x) clang: no credential, 4 failed passes since "
        '2026-01-01T00:00:00+00:00, at least 12 commits behind — "fatal: could not read Username"'
    ) in detail
    assert "Fix: Set the token." in detail


def test_out_of_date_gaps_are_optional_pass_lines_naming_repositories_and_hosts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The doctor grades `info` as PASS; the detail starts `(optional) ` so a line that
    starts `unavailable:` does not read as working, and only the operator runs it, so it
    names the repositories and forge hosts and its fix is `set …`."""
    from server.cli import doctor
    from server.memory.app import event_coverage_gaps

    rows = (
        {
            "cause": "forge_unsupported",
            "word": "unavailable",
            "reason": "{host} remotes have no PR history in Loom",
            "hosts": ("git.example.internal",),
            "setting": "",
            "action": "nothing to do",
            "names": ("git.example.internal/o/u",),
        },
        {
            "cause": "pr_history_off",
            "word": "unavailable",
            "reason": "PR history is off",
            "hosts": (),
            "setting": "LOOM_CODE_PR_HISTORY_ENABLED=true",
            "action": "",
            "names": ("github.com/o/r",),
        },
    )
    monkeypatch.setattr(doctor, "_doctor_tier_failures", lambda: None)
    monkeypatch.setattr(event_coverage_gaps, "gaps", lambda: rows)
    lines = {
        name: (grade, detail)
        for name, grade, detail in doctor._problem_checks(doctor._doctor_problems())
    }
    assert lines["problem:out_of_date_checks_pr_history_off"] == (
        doctor.PASS,
        "(optional) unavailable: out-of-date checks — 1 repository whose memories name a PR or "
        "issue: PR history is off (github.com/o/r) Fix: set LOOM_CODE_PR_HISTORY_ENABLED=true",
    )
    assert lines["problem:out_of_date_checks_forge_unsupported"] == (
        doctor.PASS,
        "(optional) unavailable: out-of-date checks — 1 repository whose memories name a PR or "
        "issue: git.example.internal remotes have no PR history in Loom "
        "(git.example.internal/o/u) Fix: nothing to do",
    )


@pytest.mark.parametrize(
    ("repo", "required", "listed"),
    [
        ("", False, []),  # the default deployment: memory only
        ("acme/widget", False, ["repo_jobs_unsandboxed", "repo_sandbox_layout_refused"]),
        ("", True, ["repo_jobs_unsandboxed", "repo_sandbox_layout_refused"]),
    ],
    ids=["no-repository", "a-repository", "sandbox-required"],
)
def test_the_sandbox_is_a_doctor_problem_only_where_a_repository_job_is_owed(
    monkeypatch: pytest.MonkeyPatch, repo: str, required: bool, listed: list[str]
) -> None:
    from server.cli import doctor
    from server.code.app.index import sandbox
    from server.settings import settings

    monkeypatch.setattr(settings, "code_ingest_enabled", True)
    monkeypatch.setattr(settings, "code_sandbox_required", required)
    monkeypatch.setattr(settings, "code_self_service_enabled", False)
    monkeypatch.setattr(settings, "code_repos_json", "")
    monkeypatch.setattr(settings, "code_repo", repo)
    monkeypatch.setattr(settings, "code_org", "acme")
    monkeypatch.setattr(settings, "code_namespace", "code-widget")
    monkeypatch.setattr(sandbox, "_available", False)  # probed: no sandbox on this host
    monkeypatch.setattr(sandbox, "layout_refusal", lambda: "sandbox: /x is inside")
    monkeypatch.setattr(doctor, "_doctor_tier_failures", lambda: None)

    lines = doctor._problem_checks(doctor._doctor_problems())

    names = sorted(name.removeprefix("problem:") for name, _, _ in lines if "sandbox" in name)
    assert names == listed


@pytest.mark.parametrize(
    ("served", "grade"),
    [(True, "FAIL"), (False, "WARN"), (None, "WARN")],
    ids=["no-saved-configuration", "a-saved-configuration-serves", "not-read"],
)
def test_the_environments_missing_embedder_key_fails_the_doctor_only_where_it_is_served(
    monkeypatch: pytest.MonkeyPatch, served: bool | None, grade: str
) -> None:
    """The doctor grades the environment's embedder and keys. Where no saved
    configuration serves, the server refuses to start without the key, so the line
    fails and the doctor's exit code with it; where one serves (or the doctor cannot
    tell), the server boots on the saved embedder and key, so the line warns."""
    from server.cli import doctor
    from server.settings import settings

    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    monkeypatch.setattr(settings, "embedding_provider", "")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.setattr("server.llm.gateway.keyless", lambda: False)
    monkeypatch.setattr(doctor, "_doctor_egress", lambda: ((), False))
    monkeypatch.setattr(doctor, "_doctor_models_served", lambda: served)

    lines = {name: g for name, g, _ in doctor._problem_checks(doctor._doctor_problems())}

    assert lines["problem:embedder_key_missing"] == getattr(doctor, grade)


@pytest.mark.parametrize(
    ("served", "grade"),
    [(True, "FAIL"), (False, "WARN"), (None, "WARN")],
    ids=["no-saved-configuration", "a-saved-configuration-serves", "not-read"],
)
def test_the_environments_local_embedder_without_fastembed_fails_the_doctor_where_it_is_served(
    monkeypatch: pytest.MonkeyPatch,
    fastembed_installed: Callable[[bool], None],
    served: bool | None,
    grade: str,
) -> None:
    """The boot refuses the local embedder without fastembed as it refuses a missing key,
    so the doctor predicts it the same way, with the install step the refusal prints."""
    from server import boot
    from server.cli import doctor
    from server.settings import settings

    monkeypatch.setattr(settings, "embedding_model", "local")
    monkeypatch.setattr(settings, "embedding_provider", "")
    fastembed_installed(False)
    monkeypatch.setattr(doctor, "_doctor_egress", lambda: ((), False))
    monkeypatch.setattr(doctor, "_doctor_models_served", lambda: served)

    lines = {name: (g, d) for name, g, d in doctor._problem_checks(doctor._doctor_problems())}

    found, detail = lines["problem:local_embedder_extra_missing"]
    assert found == getattr(doctor, grade)
    refused = boot.embedder_refusal()
    assert isinstance(refused, boot.EmbedderRefused)
    install = str(refused).split("which this environment lacks. ", 1)[1]
    assert detail.endswith(f"Fix: {install}")

    fastembed_installed(True)
    names = [name for name, _, _ in doctor._problem_checks(doctor._doctor_problems())]
    assert "problem:local_embedder_extra_missing" not in names


@pytest.mark.parametrize(
    ("served", "grade"),
    [(True, "FAIL"), (False, "WARN"), (None, "WARN")],
    ids=["no-saved-configuration", "a-saved-configuration-serves", "not-read"],
)
def test_the_environments_fake_embedder_fails_the_doctor_only_where_it_is_served(
    monkeypatch: pytest.MonkeyPatch, served: bool | None, grade: str
) -> None:
    """Fails when the doctor fails a deployment that serves a real embedder saved in
    Settings → Models & keys because its environment names the fake: no saved
    configuration names the fake, so the fake serves only without one, as for a missing
    key. With LOOM_REQUIRE_REAL_PROVIDERS=true the served fake fails the exit code."""
    from server.cli import doctor
    from server.settings import settings

    monkeypatch.setattr(settings, "embedding_model", "fake-ngram-384")
    monkeypatch.setattr(settings, "embedding_provider", "")
    monkeypatch.setattr(settings, "require_real_providers", True)
    monkeypatch.setattr(doctor, "_doctor_egress", lambda: ((), False))
    monkeypatch.setattr(doctor, "_doctor_models_served", lambda: served)

    lines = {name: (g, d) for name, g, d in doctor._problem_checks(doctor._doctor_problems())}

    found, detail = lines["problem:fake_embedder"]
    assert found == getattr(doctor, grade)
    assert ("serves instead" in detail or "could not be read" in detail) == (served is not True)


class _ConfigurationCH:
    """The doctor's ClickHouse client: `loom.provider_configuration` holds `rows`, newest
    first, or the connection or the read fails with `connect_error` or `read_error`.
    `loom.storage_authority` holds `authority`, or its read raises it. `sql` lists the
    configuration reads."""

    def __init__(
        self,
        rows: list[dict[str, Any]],
        *,
        connect_error: Exception | None = None,
        read_error: Exception | None = None,
        authority: dict[str, Any] | Exception | None = None,
    ) -> None:
        self.rows, self.connected = rows, False
        self.connect_error, self.read_error = connect_error, read_error
        self.authority = authority
        self.sql: list[str] = []

    async def connect(self) -> None:
        if self.connect_error is not None:
            raise self.connect_error
        self.connected = True

    async def disconnect(self) -> None:
        self.connected = False

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        self.sql.append(sql)
        if self.read_error is not None:
            raise self.read_error
        return self.rows

    async def query_one(self, sql: str, params: Any = None) -> dict[str, Any] | None:
        assert "loom.storage_authority" in sql
        if isinstance(self.authority, Exception):
            raise self.authority
        return self.authority


_POSTGRES_RECORD = {"authority": "postgres", "epoch": 1, "deployment_id": "d1"}


def _keyless_environment(monkeypatch: pytest.MonkeyPatch, client: _ConfigurationCH) -> None:
    """The environment's embedder lacks its key, so the doctor reads `client`."""
    from server.settings import settings

    monkeypatch.setattr(settings, "embedding_model", "text-embedding-3-large")
    monkeypatch.setattr(settings, "embedding_provider", "")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.setattr("server.llm.gateway.keyless", lambda: False)
    monkeypatch.setattr(settings, "ch_host", "localhost")
    monkeypatch.setattr("server.core.ch.get_client", lambda: client)


@pytest.mark.doctor_models_read
@pytest.mark.parametrize(
    ("states", "served"),
    [
        ([], True),
        (["active"], False),
        (["environment", "active"], True),
        (["queued", "active"], False),
    ],
    ids=["none-saved", "saved", "reset-to-the-environment", "pending-over-saved"],
)
def test_the_doctor_reads_whether_a_saved_model_configuration_serves(
    monkeypatch: pytest.MonkeyPatch, states: list[str], served: bool
) -> None:
    """The committed row decides, as at boot: a pending change serves nothing yet, and a
    reset is committed as the environment's."""
    from server.cli import doctor

    client = _ConfigurationCH([{"state": state} for state in states])
    _keyless_environment(monkeypatch, client)

    assert doctor._doctor_models_served() is served
    assert any("loom.provider_configuration" in sql for sql in client.sql)
    assert not client.connected


@pytest.mark.doctor_models_read
@pytest.mark.parametrize(
    ("connect_error", "read_error"),
    [
        (
            Exception("Code: 81. DB::Exception: Database loom does not exist. (UNKNOWN_DATABASE)"),
            None,
        ),
        (
            None,
            Exception(
                "Code: 60. DB::Exception: Unknown table expression identifier "
                "'loom.provider_configuration'. (UNKNOWN_TABLE)"
            ),
        ),
    ],
    ids=["no-database", "no-table"],
)
def test_before_the_migrations_nothing_is_saved_so_the_missing_key_fails_the_doctor(
    monkeypatch: pytest.MonkeyPatch,
    connect_error: Exception | None,
    read_error: Exception | None,
) -> None:
    """A ClickHouse no server has migrated holds no saved configuration: the first boot
    migrates, finds none and refuses to start without the key, so the line fails."""
    from server.cli import doctor

    client = _ConfigurationCH([], connect_error=connect_error, read_error=read_error)
    _keyless_environment(monkeypatch, client)
    monkeypatch.setattr(doctor, "_doctor_egress", lambda: ((), False))

    assert doctor._doctor_models_served() is True
    lines = {name: g for name, g, _ in doctor._problem_checks(doctor._doctor_problems())}
    assert lines["problem:embedder_key_missing"] == doctor.FAIL
    assert not client.connected


@pytest.mark.parametrize(
    ("model", "key", "served"),
    [
        ("fake-ngram-384", "", None),
        ("text-embedding-3-large", "", None),
        ("local", "", None),
        ("text-embedding-3-large", "sk-test-not-real", True),
    ],
    ids=["fake", "no-key", "no-fastembed", "embeds"],
)
def test_unmarked_tests_stub_only_the_saved_configuration_read(
    monkeypatch: pytest.MonkeyPatch,
    fastembed_installed: Callable[[bool], None],
    model: str,
    key: str,
    served: bool | None,
) -> None:
    """Without `doctor_models_read`, `_doctor_models_served` runs as in production and only
    the read it asks for answers "not read": an embedder that embeds by meaning answers
    True without it. Fails when production's guard changes, as this test reads it
    through the real function, or when the stub is gone: the real read would take a
    client."""
    from server.cli import doctor
    from server.settings import settings

    taken: list[bool] = []
    monkeypatch.setattr(settings, "ch_host", "clickhouse.invalid")
    monkeypatch.setattr("server.core.ch.get_client", lambda: taken.append(True))
    monkeypatch.setattr(settings, "embedding_model", model)
    monkeypatch.setattr(settings, "embedding_provider", "")
    monkeypatch.setenv("OPENAI_API_KEY", key)
    monkeypatch.setattr("server.llm.gateway.keyless", lambda: False)
    fastembed_installed(False)

    assert hasattr(doctor._doctor_models_served, "cache_clear")  # the real, cached function
    assert doctor._doctor_saved_configuration_served() is None
    assert doctor._doctor_models_served() is served
    assert taken == []


@pytest.mark.doctor_models_read
@pytest.mark.parametrize("ch_host", ["", "localhost"], ids=["no-clickhouse", "clickhouse-down"])
def test_the_doctor_cannot_tell_whether_a_saved_configuration_serves_without_clickhouse(
    monkeypatch: pytest.MonkeyPatch, ch_host: str
) -> None:
    from server.cli import doctor
    from server.settings import settings

    client = _ConfigurationCH([], connect_error=OSError("clickhouse down"))
    _keyless_environment(monkeypatch, client)
    monkeypatch.setattr(settings, "ch_host", ch_host)

    assert doctor._doctor_models_served() is None
    assert client.sql == []


@pytest.mark.doctor_models_read
def test_the_doctor_reads_the_saved_configuration_once_and_only_for_a_missing_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`--json` builds the problem list twice, and only the missing-key line reads the
    answer: an embedder with its key costs no read."""
    from server.cli import doctor

    client = _ConfigurationCH([{"state": "active"}])
    _keyless_environment(monkeypatch, client)
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test-not-real")
    assert doctor._doctor_models_served() is True
    assert client.sql == []

    monkeypatch.delenv("OPENAI_API_KEY")
    doctor._doctor_models_served.cache_clear()
    assert [doctor._doctor_models_served() for _ in range(2)] == [False, False]
    assert len(client.sql) == 1


@pytest.mark.doctor_models_read
@pytest.mark.parametrize(
    ("installed", "served", "reads"),
    [(False, False, 1), (True, True, 0)],
    ids=["without-fastembed", "with-fastembed"],
)
def test_the_doctor_reads_the_saved_configuration_for_a_local_embedder_without_fastembed(
    monkeypatch: pytest.MonkeyPatch,
    fastembed_installed: Callable[[bool], None],
    installed: bool,
    served: bool,
    reads: int,
) -> None:
    """The boot refuses the environment's local embedder without fastembed only where no
    saved configuration serves, so the doctor reads which, as for a missing key."""
    from server.cli import doctor
    from server.settings import settings

    client = _ConfigurationCH([{"state": "active"}])
    _keyless_environment(monkeypatch, client)
    monkeypatch.setattr(settings, "embedding_model", "local")
    fastembed_installed(installed)

    assert doctor._doctor_models_served() is served
    assert len(client.sql) == reads
    assert not client.connected


@pytest.mark.doctor_models_read
def test_the_doctor_reads_the_saved_configuration_for_the_fake_embedder(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A committed saved configuration replaces an environment fake as it replaces an
    embedder without its key: the doctor reads which serves, once."""
    from server.cli import doctor
    from server.settings import settings

    client = _ConfigurationCH([{"state": "active"}])
    _keyless_environment(monkeypatch, client)
    monkeypatch.setattr(settings, "embedding_model", "fake-ngram-384")

    assert [doctor._doctor_models_served() for _ in range(2)] == [False, False]
    assert len(client.sql) == 1
    assert not client.connected


@pytest.mark.doctor_models_read
@pytest.mark.parametrize(
    ("copied", "served", "read"),
    [(False, False, "clickhouse"), (True, True, "postgres")],
    ids=["before-the-copy", "copied"],
)
def test_under_postgres_the_doctor_reads_where_the_boot_reads(
    monkeypatch: pytest.MonkeyPatch, copied: bool, served: bool, read: str
) -> None:
    """ClickHouse's rows until the upgrade's copy has passed, Postgres's after it, and the
    deployment is checked before either: here ClickHouse holds a saved configuration and
    Postgres none, so the grade follows the store read."""
    from server.cli import doctor
    from server.core import mode_steps, pg, pg_profile
    from server.insights.store import pg_provider_configuration

    client = _ConfigurationCH([{"state": "active"}], authority=_POSTGRES_RECORD)
    _keyless_environment(monkeypatch, client)
    checked: list[Any] = []

    async def check_configured(ch: Any) -> None:
        checked.append(ch)

    async def open_steps(steps: list[str]) -> list[str]:
        return [] if copied else list(steps)

    async def postgres_rows() -> list[dict[str, Any]]:
        client.sql.append("postgres")
        return []

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_profile, "check_configured", check_configured)
    monkeypatch.setattr(mode_steps, "open_steps", open_steps)
    monkeypatch.setattr(pg_provider_configuration, "rows", postgres_rows)

    assert doctor._doctor_models_served() is served
    assert checked == [client]
    assert [s if s == "postgres" else "clickhouse" for s in client.sql] == [read]
    assert not client.connected


@pytest.mark.doctor_models_read
@pytest.mark.parametrize(
    "authority",
    [
        None,
        DatabaseError(
            "Code: 60. DB::Exception: Unknown table expression identifier "
            "'loom.storage_authority'. (UNKNOWN_TABLE)"
        ),
    ],
    ids=["no-record", "no-authority-table"],
)
def test_under_postgres_a_clickhouse_no_server_booted_fails_the_missing_key(
    monkeypatch: pytest.MonkeyPatch, authority: Exception | None
) -> None:
    """`loom migrate` ran and no boot recorded the Postgres authority, which a boot does
    before it serves, so nothing saved a configuration: the first boot finds none and
    refuses without the key. The deployment check, which refuses a ClickHouse that records
    no authority, and the configuration read are skipped."""
    from server.cli import doctor
    from server.core import mode_steps, pg, pg_profile

    client = _ConfigurationCH([{"state": "active"}], authority=authority)
    _keyless_environment(monkeypatch, client)
    checked: list[Any] = []

    async def check_configured(ch: Any) -> None:
        checked.append(ch)

    async def open_steps(steps: list[str]) -> list[str]:
        checked.append(steps)
        return list(steps)

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_profile, "check_configured", check_configured)
    monkeypatch.setattr(mode_steps, "open_steps", open_steps)

    assert doctor._doctor_models_served() is True
    assert checked == []
    assert client.sql == []
    assert not client.connected


@pytest.mark.doctor_models_read
@pytest.mark.parametrize(
    "authority",
    [
        DatabaseError("Code: 210. DB::NetException: Connection reset by peer. (NETWORK_ERROR)"),
        {"authority": "clickhouse", "epoch": 1, "deployment_id": "d1"},
        {"authority": "migrating", "epoch": 2, "deployment_id": "d1"},
    ],
    ids=["record-unread", "clickhouse-record", "migrating-record"],
)
def test_under_postgres_an_authority_record_the_doctor_cannot_use_is_not_read_as_none(
    monkeypatch: pytest.MonkeyPatch, authority: Exception | dict[str, Any]
) -> None:
    """Only a missing record or table means no boot saved anything. A record read that
    fails, or one naming another authority, cannot say whether a configuration serves:
    the line warns, and no configuration is read."""
    from server.cli import doctor
    from server.core import pg

    client = _ConfigurationCH([{"state": "active"}], authority=authority)
    _keyless_environment(monkeypatch, client)
    monkeypatch.setattr(pg, "enabled", lambda: True)

    assert doctor._doctor_models_served() is None
    assert client.sql == []
    assert not client.connected


def test_doctor_reports_jwt_secret_status(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """jwt_secret PASS when settings.jwt_secret is non-empty; FAIL when
    empty. The user-facing message is actionable."""
    from server.settings import settings

    monkeypatch.setattr(settings, "jwt_secret", "")
    monkeypatch.setattr("httpx.Client", _failing_httpx_client)

    from server.cli.doctor import _cmd_doctor

    _cmd_doctor(argparse.Namespace())
    out = capsys.readouterr().out
    assert "[FAIL]  jwt_secret" in out
    assert "LOOM_JWT_SECRET" in out
    assert "mint-token" in out  # the actionable hint


def test_doctor_skips_ch_when_host_unset(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """settings_load FAILs if ch_host is empty; the CH probe must NOT
    fire (no point hitting localhost when the operator didn't tell us
    where CH is)."""
    from server.settings import settings

    monkeypatch.setattr(settings, "ch_host", "")
    monkeypatch.setattr("httpx.Client", _failing_httpx_client)

    from server.cli.doctor import _cmd_doctor

    rc = _cmd_doctor(argparse.Namespace())
    out = capsys.readouterr().out
    assert "[FAIL]  settings_load" in out
    assert "LOOM_CH_HOST is empty" in out
    # CH check should report "skipped" rather than spuriously failing
    assert "skipped" in out
    assert rc == 1


def test_doctor_exit_code_0_when_all_pass(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every check passes → exit code 0."""
    from server.settings import settings

    monkeypatch.setattr(settings, "ch_host", "ch.example.com")
    monkeypatch.setattr(settings, "ch_port", 8443)
    monkeypatch.setattr(settings, "jwt_secret", "test-secret")
    monkeypatch.setattr("httpx.Client", _passing_httpx_client)
    _session_search_reads(monkeypatch, _SessionPartsCH())

    from server.cli.doctor import _cmd_doctor

    rc = _cmd_doctor(argparse.Namespace())
    out = capsys.readouterr().out
    assert "[PASS]  clickhouse_preflight" in out
    assert "[PASS]  clickhouse_version" in out
    assert rc == 0
    assert re.search(r"All \d+ checks passed\.", out), out


def test_the_clickhouse_version_line_compares_the_oldest_replica_with_the_floor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PASS names the version and the floor; FAIL below the floor carries the refusal boot
    gives; an unreadable version fails the line without crashing the doctor."""
    from server.cli import doctor
    from server.core.schema import preflight

    def answers(value: str | Exception) -> None:
        def read() -> str:
            if isinstance(value, Exception):
                raise value
            return value

        monkeypatch.setattr(preflight, "read_oldest_version", read)

    answers("26.9.1.882")
    assert doctor._doctor_clickhouse_version() == (
        "clickhouse_version",
        doctor.PASS,
        "ClickHouse 26.9.1.882 on every replica; floor 26.8.66.20",
    )
    answers("26.8.12.3")
    assert doctor._doctor_clickhouse_version() == (
        "clickhouse_version",
        doctor.FAIL,
        "ClickHouse 26.8.12.3 is older than 26.8.66.20, the oldest release Loom runs on: "
        "upgrade ClickHouse",
    )
    answers(preflight.PreflightError("cannot read every replica's version: down"))
    assert doctor._doctor_clickhouse_version() == (
        "clickhouse_version",
        doctor.FAIL,
        "cannot read every replica's version: down",
    )
    answers(TimeoutError("read timed out"))
    assert doctor._doctor_clickhouse_version() == (
        "clickhouse_version",
        doctor.FAIL,
        "TimeoutError: read timed out",
    )


def test_doctor_exit_code_1_when_any_fail(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Any check fails → exit code 1, with a 'N check(s) failed' summary."""
    from server.cli import doctor
    from server.settings import settings

    monkeypatch.setattr(settings, "ch_host", "ch.example.com")
    monkeypatch.setattr(settings, "jwt_secret", "test-secret")
    monkeypatch.setattr("httpx.Client", _failing_httpx_client)
    monkeypatch.setattr(doctor, "_doctor_egress", lambda: ((), False))

    from server.cli.doctor import _cmd_doctor

    rc = _cmd_doctor(argparse.Namespace())
    out = capsys.readouterr().out
    assert rc == 1
    assert "check(s) failed" in out


class _SessionPartsCH:
    """The doctor's ClickHouse client: each session-search probe keeps `lacking` parts
    past its text index, or fails."""

    def __init__(self, lacking: int = 0, *, fails: bool = False) -> None:
        self.lacking, self.fails = lacking, fails

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        if self.fails:
            raise RuntimeError("EXPLAIN is not allowed")
        index = "content_lc_text" if "memory_evidence" in sql else "content_text"
        skip = {"Type": "Skip", "Name": index, "Selected Parts": self.lacking}
        plan = [{"Plan": {"Node Type": "ReadFromMergeTree", "Indexes": [skip]}}]
        return [{"explain": json.dumps(plan)}]


def _session_search_reads(
    monkeypatch: pytest.MonkeyPatch, ch: _SessionPartsCH, *, refused: bool = False
) -> None:
    """The doctor's session-search read goes to `ch`, connected without a server, or is
    refused at connect; the extraction worker is on and the embedder is real."""
    from server.cli import doctor
    from server.core import ch as ch_module
    from server.embedding import embedder
    from server.settings import settings

    async def connect(*_a: Any, **_k: Any) -> None:
        if refused:
            raise ConnectionRefusedError("refused")

    async def disconnect(*_a: Any, **_k: Any) -> None:
        return None

    monkeypatch.setattr(doctor, "connect_declared", connect)
    monkeypatch.setattr(doctor, "disconnect", disconnect)
    monkeypatch.setattr(ch_module, "get_client", lambda: ch)
    monkeypatch.setattr(settings, "extraction_queue_enabled", True)
    monkeypatch.setattr(embedder, "embedder_is_fake", lambda: False)


def test_the_doctor_prints_each_session_search_gap_with_its_fix(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when `loom doctor` leaves out a gap in past-session search that `ops.health`
    reports (the extraction worker off, old parts without the text indexes), prints one
    without its fix, or grades one other than WARN."""
    from server.cli.doctor import _cmd_doctor
    from server.insights.app.ops import SESSION_BUILD_COMMANDS
    from server.knowledge.domain.session_refs import GAP_EXTRACTION_OFF
    from server.settings import settings

    monkeypatch.setattr(settings, "ch_host", "ch.example.com")
    monkeypatch.setattr(settings, "jwt_secret", "test-secret")
    monkeypatch.setattr("httpx.Client", _passing_httpx_client)
    _session_search_reads(monkeypatch, _SessionPartsCH(lacking=2))
    monkeypatch.setattr(settings, "extraction_queue_enabled", False)

    _cmd_doctor(argparse.Namespace(json=True))
    checks = json.loads(capsys.readouterr().out)["checks"]
    worker, parts = (c for c in checks if c["name"] == "session_search")
    assert worker == {
        "name": "session_search",
        "grade": "WARN",
        "detail": f"{GAP_EXTRACTION_OFF} Fix: set LOOM_EXTRACTION_QUEUE_ENABLED=true",
    }
    assert parts["grade"] == "WARN"
    assert parts["detail"].startswith("partial: session word search — 4 old parts not indexed")
    assert all(f"{command}" in parts["detail"] for command in SESSION_BUILD_COMMANDS)


_BY_MEANING = "session search reads recorded and kept turns by words and by meaning"


@pytest.mark.parametrize(
    ("model", "served", "problem", "grade", "session"),
    [
        ("fake-ngram-384", True, "fake_embedder", "WARN", "gap"),
        ("fake-ngram-384", False, "fake_embedder", "WARN", "by-meaning"),
        ("fake-ngram-384", None, "fake_embedder", "WARN", "not-checked"),
        ("text-embedding-3-large", True, "embedder_key_missing", "FAIL", "gap"),
        ("local", True, "local_embedder_extra_missing", "FAIL", "gap"),
        ("text-embedding-3-large", False, "embedder_key_missing", "WARN", "by-meaning"),
        ("text-embedding-3-large", None, "embedder_key_missing", "WARN", "not-checked"),
    ],
    ids=[
        "fake-served",
        "fake-saved",
        "fake-unread",
        "no-key-served",
        "no-fastembed-served",
        "no-key-saved",
        "no-key-unread",
    ],
)
def test_the_doctors_session_line_for_the_embedder_follows_which_configuration_serves(
    monkeypatch: pytest.MonkeyPatch,
    fastembed_installed: Callable[[bool], None],
    model: str,
    served: bool | None,
    problem: str,
    grade: str,
    session: str,
) -> None:
    """Fails when the doctor's session line says "by meaning" beside an embedder problem
    for the same cause, when a gap gives a fix other than its problem line's, or when the
    fake's line is a gap where a saved configuration serves instead. `served` is what the
    saved-configuration read answers."""
    from server.cli import doctor
    from server.embedding import embedder
    from server.settings import settings

    is_fake = embedder.embedder_is_fake  # the real one, which the reads replace
    _session_search_reads(monkeypatch, _SessionPartsCH())
    monkeypatch.setattr(embedder, "embedder_is_fake", is_fake)
    monkeypatch.setattr(settings, "embedding_model", model)
    monkeypatch.setattr(settings, "embedding_provider", "")
    monkeypatch.setattr(settings, "ch_reader_user", "")
    monkeypatch.setattr(settings, "require_real_providers", False)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.setattr("server.llm.gateway.keyless", lambda: False)
    fastembed_installed(False)
    monkeypatch.setattr(doctor, "_doctor_egress", lambda: ((), False))
    asked: list[bool | None] = []

    def read() -> bool | None:
        asked.append(served)
        return served

    monkeypatch.setattr(doctor, "_doctor_saved_configuration_served", read)

    lines = doctor._doctor_session_search_checks()
    problems = {n: (g, d) for n, g, d in doctor._problem_checks(doctor._doctor_problems())}

    assert len(asked) == 1  # once: the answer is cached
    found, detail = problems[f"problem:{problem}"]
    assert found == getattr(doctor, grade)
    fix = detail.split(" Fix: ", 1)[1]
    expected = {
        "by-meaning": (doctor.PASS, _BY_MEANING),
        "not-checked": (
            doctor.WARN,
            "not checked: session search by meaning — which model configuration serves "
            f"could not be read Fix: see the problem:{problem} line",
        ),
    }
    if session == "gap":
        [(name, line_grade, line)] = lines
        assert (name, line_grade) == ("session_search", doctor.WARN)
        assert line.startswith("unavailable: session search by meaning — ")
        assert line.endswith(f" Fix: {fix}")
        assert "sets LOOM_EMBEDDING_MODEL" not in line
    else:
        assert lines == [("session_search", *expected[session])]
    if problem == "fake_embedder" and served is True:
        assert fix == embedder.FAKE_EMBEDDER_FIX


def test_session_search_with_no_gap_is_one_pass_line_and_an_unread_one_a_warn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a deployment with every part of session search prints anything but
    one PASS line, or when parts the doctor cannot read, or a ClickHouse that refuses
    the connection, fail the doctor's exit code or crash it."""
    from server.cli import doctor

    _session_search_reads(monkeypatch, _SessionPartsCH())
    assert doctor._doctor_session_search_checks() == [
        (
            "session_search",
            doctor.PASS,
            "session search reads recorded and kept turns by words and by meaning",
        )
    ]
    _session_search_reads(monkeypatch, _SessionPartsCH(fails=True))
    [(name, grade, detail)] = doctor._doctor_session_search_checks()
    assert (name, grade) == ("session_search", doctor.WARN)
    assert "Fix: check SELECT on loom.conversations, loom.memory_evidence" in detail
    _session_search_reads(monkeypatch, _SessionPartsCH(), refused=True)
    assert doctor._doctor_session_search_checks() == [
        ("session_search", doctor.WARN, "not checked: ConnectionRefusedError: refused")
    ]


CAP = "knowledge_source_permission_lag_max_seconds"


@pytest.fixture
def capped_count(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The reads `sources_capped` makes, stubbed: the stored overrides it loads
    (`stored`), the count it answers (`count`, or an exception to raise) and what it was
    asked (`asked`, the caps counted against; `connected`, the connect's keywords)."""
    from server.cli import doctor
    from server.core import ch as ch_module
    from server.core import runtime_overrides
    from server.knowledge.store import sources as source_store
    from server.settings import settings

    world: dict[str, Any] = {"stored": {}, "count": 0, "asked": [], "connected": []}

    async def connect(*_a: Any, **kw: Any) -> None:
        world["connected"].append(kw)

    async def disconnect(*_a: Any) -> None:
        return None

    async def load(**_k: Any) -> dict[str, Any]:
        return {runtime_overrides.SETTING: world["stored"]}

    async def count(cap: int, **_k: Any) -> int:
        world["asked"].append(cap)
        if isinstance(world["count"], BaseException):
            raise world["count"]
        return int(world["count"])

    monkeypatch.setattr(doctor, "connect_declared", connect)
    monkeypatch.setattr(doctor, "disconnect", disconnect)
    monkeypatch.setattr(ch_module, "get_client", lambda: object())
    monkeypatch.setattr(runtime_overrides, "load", load)
    monkeypatch.setattr(source_store, "count_bound_above", count)
    monkeypatch.setattr(settings, CAP, 21_600)
    monkeypatch.setattr(settings, "knowledge_source_sync_interval_seconds", 900)
    return world


def test_sources_read_at_the_permission_bound_cap_are_counted_against_the_stored_cap(
    capped_count: dict[str, Any],
) -> None:
    """Fails when the doctor counts against the environment's cap rather than the stored
    override the server applies, applies that override to this process's settings (every
    later line would grade with it), takes an override the server ignores, grades a
    capped source as a failure, or reads without checking the deployment it reads."""
    from server.cli import doctor
    from server.settings import settings

    capped_count["stored"] = {(CAP,): 7200}
    assert doctor._doctor_sources_capped_check() == (
        "sources_capped",
        doctor.PASS,
        "no mirrored source's bound is above the cap (7200 s)",
    )
    assert settings.knowledge_source_permission_lag_max_seconds == 21_600
    assert capped_count["connected"][0]["check_authority"] is True
    capped_count["count"] = 1
    name, grade, detail = doctor._doctor_sources_capped_check()
    assert (name, grade, capped_count["asked"]) == ("sources_capped", doctor.WARN, [7200, 7200])
    assert detail.startswith(
        f"1 mirrored source(s) store a permission_lag_bound_s above {CAP} (7200 s) and are "
        "read at the cap. Fix: none to keep the cap;"
    )
    assert f"`loom settings set {CAP} <seconds>`" in detail
    # Below the setting's least value: the server ignores it and applies the environment's.
    capped_count["stored"] = {(CAP,): 10}
    assert doctor._doctor_sources_capped_check()[2].startswith(
        f"1 mirrored source(s) store a permission_lag_bound_s above {CAP} (21600 s)"
    )


def test_a_cap_below_the_least_bound_is_a_warning_naming_the_cap_to_set(
    capped_count: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a cap below twice the sync interval, which refuses every bound an
    assignment sends, passes unnoticed."""
    from server.cli import doctor
    from server.settings import settings

    monkeypatch.setattr(settings, "knowledge_source_sync_interval_seconds", 14_400)
    name, grade, detail = doctor._doctor_sources_capped_check()
    assert (name, grade) == ("sources_capped", doctor.WARN)
    assert detail == (
        f"{CAP} (21600 s) is below the least permission_lag_bound_s, twice "
        "knowledge_source_sync_interval_seconds (28800 s): every bound an assignment sends "
        "is refused, and an access list can expire before the turn that reads it again. "
        f"Fix: raise the cap to at least 28800 s (`loom settings set {CAP} 28800`), or "
        "lower LOOM_KNOWLEDGE_SOURCE_SYNC_INTERVAL_SECONDS."
    )
    capped_count["count"] = 2
    assert "again. 2 mirrored source(s) store" in doctor._doctor_sources_capped_check()[2]


@pytest.mark.parametrize(
    ("error", "detail"),
    [
        (ConnectionRefusedError("refused"), "not checked: ConnectionRefusedError: refused"),
        (TimeoutError(), "not checked: TimeoutError: no answer within 5 s"),
    ],
)
def test_an_unread_count_is_a_warning_naming_why(
    capped_count: dict[str, Any], error: BaseException, detail: str
) -> None:
    from server.cli import doctor

    capped_count["count"] = error
    assert doctor._doctor_sources_capped_check() == ("sources_capped", doctor.WARN, detail)


# ----------------------------------------------------------------------
# httpx stubs
# ----------------------------------------------------------------------


class _FailingHTTPXClient:
    def __init__(self, *a, **kw):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return None

    def get(self, *a, **kw):
        raise RuntimeError("synthetic httpx failure")


class _PassingHTTPXResponse:
    status_code = 200


class _PassingHTTPXClient:
    def __init__(self, *a, **kw):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return None

    def get(self, *a, **kw):
        return _PassingHTTPXResponse()


def _failing_httpx_client(*a, **kw):
    return _FailingHTTPXClient()


def _passing_httpx_client(*a, **kw):
    return _PassingHTTPXClient()


@pytest.mark.parametrize(
    ("secure", "port", "password", "want"),
    [
        (None, 8443, "pw", ("https://h:8443", ("u", "pw"))),
        (None, 8123, "", ("http://h:8123", None)),
        (True, 8123, "pw", ("https://h:8123", ("u", "pw"))),
        (False, 8443, "", ("http://h:8443", None)),
    ],
)
def test_the_doctor_probes_and_queries_one_resolved_endpoint(
    secure: bool | None, port: int, password: str, want: tuple[str, tuple[str, str] | None]
) -> None:
    from types import SimpleNamespace

    from server.cli import doctor

    s = SimpleNamespace(
        ch_secure=secure, ch_port=port, ch_host="h", ch_user="u", ch_password=password
    )
    assert doctor._doctor_ch_endpoint(s) == want


def test_doctor_reports_a_reachable_bind_without_safeguards(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.settings import settings

    monkeypatch.setattr("httpx.Client", _failing_httpx_client)
    from server.cli.doctor import _cmd_doctor

    monkeypatch.setattr(settings, "public_base_url", "")
    monkeypatch.setattr(settings, "bind_host", "127.0.0.1")
    _cmd_doctor(argparse.Namespace())
    assert "problem:public_base_url_missing" not in capsys.readouterr().out

    monkeypatch.setattr(settings, "bind_host", "0.0.0.0")
    _cmd_doctor(argparse.Namespace())
    assert "problem:public_base_url_missing" in capsys.readouterr().out
