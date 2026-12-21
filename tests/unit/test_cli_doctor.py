"""Tests for `loom doctor` (server/cli/doctor.py _cmd_doctor).

The doctor's live checks: Python version, settings load, JWT secret,
ClickHouse reachability and LLM provider resolution.
Each check runs independently — a failure on one doesn't abort the
report. Exit code 0 iff every check passed.
"""

from __future__ import annotations

import argparse
import asyncio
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


_SERVED_KINDS = pytest.mark.parametrize(
    "kind",
    ["environment", "saved-embeds", "saved-cannot-embed", "saved-unopened", "unread"],
)


def _served_as(kind: str, model: str, reason: Any) -> Any:
    """What `_doctor_models_served` answers for `kind`: the environment's settings serve,
    a saved configuration serves an embedder (`model`) that embeds here or cannot
    (`reason`), one serves whose envelope this environment's secret does not open, or
    which serves could not be read."""
    from server.cli.doctor import _Served
    from server.embedding.embedder import SavedEmbedder

    return {
        "environment": _Served(True),
        "saved-embeds": _Served(False, SavedEmbedder(model, None)),
        "saved-cannot-embed": _Served(False, SavedEmbedder(model, reason)),
        "saved-unopened": _Served(False),
        "unread": _Served(None, unread=_UNREAD),
    }[kind]


# Why a test's read of the saved configurations failed, as the doctor prints it.
_UNREAD = "OSError: clickhouse down"


# Where a process refuses to start, so the doctor's exit code fails.
_REFUSES = ("environment", "saved-cannot-embed")


@_SERVED_KINDS
def test_the_doctor_fails_a_missing_embedder_key_where_the_embedder_that_serves_lacks_it(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """Fails when the doctor passes a deployment whose server refuses to start for the
    key. Without a saved configuration the environment's embedder serves; with one, its
    embedder serves with the keys saved with it and then the environment's, so the line
    fails where neither holds the key, naming the saved configuration. It warns where the
    saved embedder embeds (a reset to the environment's would be refused), where the
    envelope does not open with this environment's secret, and where the doctor cannot
    read which serves."""
    from server.cli import doctor
    from server.embedding.embedder import KeysMissing
    from server.settings import settings

    model = "text-embedding-3-large"
    monkeypatch.setattr(settings, "embedding_model", model)
    monkeypatch.setattr(settings, "embedding_provider", "")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.setattr("server.llm.gateway.keyless", lambda: False)
    monkeypatch.setattr(doctor, "_doctor_egress", lambda: ((), False))
    served = _served_as(kind, model, KeysMissing(("OPENAI_API_KEY",)))
    monkeypatch.setattr(doctor, "_doctor_models_served", lambda: served)

    lines = doctor._problem_checks(doctor._doctor_problems())

    [(grade, detail)] = [(g, d) for n, g, d in lines if n == "problem:embedder_key_missing"]
    assert grade == (doctor.FAIL if kind in _REFUSES else doctor.WARN)
    named = "The configuration saved in Settings → Models & keys serves text-embedding-3-large"
    assert detail.startswith(named) == (kind == "saved-cannot-embed")
    if kind == "saved-unopened":
        assert "LOOM_JWT_SECRET does not open" in detail and "not checked" in detail
    assert (f"could not be read ({_UNREAD})" in detail) == (kind == "unread")


@_SERVED_KINDS
def test_the_doctor_fails_a_local_embedder_without_fastembed_where_it_serves(
    monkeypatch: pytest.MonkeyPatch, fastembed_installed: Callable[[bool], None], kind: str
) -> None:
    """The boot refuses the local embedder without fastembed as it refuses a missing key,
    whether the environment or a saved configuration names it, so the doctor grades it
    the same way, with the install step the boot refusal prints for the environment's."""
    from server import boot
    from server.cli import doctor
    from server.embedding.embedder import LocalExtraMissing
    from server.settings import settings

    monkeypatch.setattr(settings, "embedding_model", "local")
    monkeypatch.setattr(settings, "embedding_provider", "")
    fastembed_installed(False)
    monkeypatch.setattr(doctor, "_doctor_egress", lambda: ((), False))
    served = _served_as(kind, "local:bge-base", LocalExtraMissing())
    monkeypatch.setattr(doctor, "_doctor_models_served", lambda: served)

    lines = doctor._problem_checks(doctor._doctor_problems())

    [(grade, detail)] = [(g, d) for n, g, d in lines if n == "problem:local_embedder_extra_missing"]
    assert grade == (doctor.FAIL if kind in _REFUSES else doctor.WARN)
    if kind == "saved-cannot-embed":
        assert detail.startswith(
            "The configuration saved in Settings → Models & keys serves local:bge-base, "
            "which runs on the local embedder's fastembed package"
        )
    else:
        refused = boot.embedder_refusal()
        assert isinstance(refused, boot.LocalEmbedderRefused)
        install = str(refused).split("which this environment lacks. ", 1)[1]
        assert detail.endswith(f"Fix: {install}")

    fastembed_installed(True)
    names = [name for name, _, _ in doctor._problem_checks(doctor._doctor_problems())]
    assert ("problem:local_embedder_extra_missing" in names) == (kind == "saved-cannot-embed")


@_SERVED_KINDS
def test_the_environments_fake_embedder_fails_the_doctor_only_where_it_is_served(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """Fails when the doctor fails a deployment that serves a real embedder saved in
    Settings → Models & keys because its environment names the fake: no saved
    configuration names the fake, so the fake serves only without one, as for a missing
    key. With LOOM_REQUIRE_REAL_PROVIDERS=true the served fake fails the exit code. A
    saved embedder without its key fails it on its own line."""
    from server.cli import doctor
    from server.embedding.embedder import KeysMissing
    from server.settings import settings

    monkeypatch.setattr(settings, "embedding_model", "fake-ngram-384")
    monkeypatch.setattr(settings, "embedding_provider", "")
    monkeypatch.setattr(settings, "require_real_providers", True)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.setattr("server.llm.gateway.keyless", lambda: False)
    monkeypatch.setattr(doctor, "_doctor_egress", lambda: ((), False))
    served = _served_as(kind, "text-embedding-3-large", KeysMissing(("OPENAI_API_KEY",)))
    monkeypatch.setattr(doctor, "_doctor_models_served", lambda: served)

    lines = {name: (g, d) for name, g, d in doctor._problem_checks(doctor._doctor_problems())}

    found, detail = lines["problem:fake_embedder"]
    assert found == (doctor.FAIL if kind == "environment" else doctor.WARN)
    assert ("serves" in detail or "could not be read" in detail) == (kind != "environment")
    key = lines.get("problem:embedder_key_missing")
    assert (key[0] if key else None) == (doctor.FAIL if kind == "saved-cannot-embed" else None)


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
_SIGNING_SECRET = "test-signing-secret-at-least-32-chars"


def _saved_row(
    monkeypatch: pytest.MonkeyPatch,
    state: str = "active",
    *,
    embedding: dict[str, Any] | None = None,
    keys: dict[str, str] | None = None,
) -> dict[str, Any]:
    """A configuration row whose envelope is sealed under this test's LOOM_JWT_SECRET, as a
    dashboard save seals it: the embedder (`text-embedding-3-large` unless `embedding`
    names another) and the keys given with it, an OpenAI key unless `keys` says
    otherwise."""
    from server.insights.api.models_provider_setup import ProviderSetupInput
    from server.insights.app.provider_credentials import seal_configuration
    from server.settings import settings

    monkeypatch.setattr(settings, "jwt_secret", _SIGNING_SECRET)
    monkeypatch.setattr(settings, "jwt_secret_previous", "")
    setup = ProviderSetupInput.model_validate(
        {
            "llm": {"provider": "anthropic", "model": "claude-test"},
            "embedding": embedding or {"provider": "openai", "model": "text-embedding-3-large"},
            "keys": {"openai": "sk-test-not-real"} if keys is None else keys,
        }
    )
    return {"state": state, "envelope": seal_configuration(setup, {})}


def _keyless_environment(monkeypatch: pytest.MonkeyPatch, client: _ConfigurationCH) -> None:
    """The environment's embedder lacks its key, and the doctor reads `client`."""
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
    reset is committed as the environment's. A saved one is opened for its embedder."""
    from server.cli import doctor
    from server.embedding.embedder import SavedEmbedder

    client = _ConfigurationCH([_saved_row(monkeypatch, state) for state in states])
    _keyless_environment(monkeypatch, client)

    answer = doctor._doctor_models_served()
    assert answer.models_served is served
    assert answer.saved_embedder == (
        None if served else SavedEmbedder("text-embedding-3-large", None)
    )
    assert any("loom.provider_configuration" in sql for sql in client.sql)
    assert not client.connected


@pytest.mark.doctor_models_read
@pytest.mark.parametrize(
    ("keys", "environment", "verdict"),
    [
        ({"openai": "sk-test-not-real"}, "", "embeds"),
        ({}, "sk-env-not-real", "embeds"),
        ({}, "", "lacks-the-key"),
        ({"openai": ""}, "sk-env-not-real", "lacks-the-key"),
    ],
    ids=["saved-with-the-key", "key-in-the-environment", "neither", "saved-empty-key"],
)
def test_the_doctor_opens_the_saved_configuration_for_the_key_its_embedder_needs(
    monkeypatch: pytest.MonkeyPatch, keys: dict[str, str], environment: str, verdict: str
) -> None:
    """Fails when the doctor passes a saved configuration that does not hold its
    embedder's key: a dashboard save seals only the keys given in the form or saved
    before, and a loaded configuration uses its own keys, an empty one too, then the
    environment's. Where neither holds it the server loads that configuration and refuses
    to start, so the line fails and the session line is the gap; whatever the
    environment's embedder is, since the saved one replaces it."""
    from server.cli import doctor
    from server.embedding.embedder import KeysMissing, SavedEmbedder

    client = _ConfigurationCH([_saved_row(monkeypatch, keys=keys)])
    _keyless_environment(monkeypatch, client)
    if environment:
        monkeypatch.setenv("OPENAI_API_KEY", environment)
    monkeypatch.setattr(doctor, "_doctor_egress", lambda: ((), False))

    reason = KeysMissing(("OPENAI_API_KEY",)) if verdict == "lacks-the-key" else None
    empty = "openai" in keys and environment != ""
    assert doctor._doctor_models_served() == doctor._Served(
        False, SavedEmbedder("text-embedding-3-large", reason, saved_empty=empty)
    )
    lines = doctor._problem_checks(doctor._doctor_problems())
    found = [(g, d) for n, g, d in lines if n == "problem:embedder_key_missing"]
    if verdict == "lacks-the-key":
        [(grade, detail)] = found
        assert grade == doctor.FAIL
        if empty:  # setting the environment's key would change nothing
            assert (
                "that configuration saves an empty OPENAI_API_KEY, which the environment's "
                "does not replace" in detail
            )
            assert "environment of every server" not in detail
            # A process that loads it refuses to start: with none running, a server with
            # the keyless gateway the empty key was saved under starts and saves it, or,
            # where that gateway no longer answers the save's check, resets to the
            # environment's settings, published first where they change the embedding space.
            assert detail.split(" Fix: ", 1)[1] == (
                "Save OPENAI_API_KEY in Settings → Models & keys on a server that still "
                "runs. Where none runs, start one with the keyless inference gateway that "
                "configuration was saved under (LOOM_INFERENCE_TOKEN_URL, or "
                "LOOM_INFERENCE_WORKLOAD_TOKEN_MODE=bearer), which needs no key, and save it "
                "there. That save's check calls the gateway with the gateway's token, not the "
                "key, so where the gateway no longer answers it fails with "
                "MODEL_VALIDATION_FAILED: choose Use environment configuration on that server "
                "instead, with OPENAI_API_KEY and the saved embedding model and width in the "
                "environment. In a deployment (LOOM_DEPLOYMENT=1) whose environment held "
                "another embedding model or width, publish the new environment before the "
                "reset (loom deployment publish --yes, or a new mustMatchChange.publish token "
                "in the Helm upgrade that sets them): until then the server answers the reset "
                "and the Models page's reads with 503 CONFIG_DRIFT. Then start every process "
                "without the gateway settings."
            )
        else:
            assert "neither that configuration nor the environment holds one" in detail
        assert "sk-" not in detail
    elif environment:
        assert found == []  # the environment's embedder has its key too
    else:
        assert [g for g, _ in found] == [doctor.WARN]  # a reset to it would be refused
    assert len(client.sql) == 1


@pytest.mark.doctor_models_read
def test_the_doctor_does_not_check_a_saved_configuration_its_secret_does_not_open(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A server opens the envelope with LOOM_JWT_SECRET (or LOOM_JWT_SECRET_PREVIOUS) and
    refuses to start where neither opens it; the doctor run with another secret cannot
    tell whether it holds the key, so the line warns that it is not checked, and the
    session line says so, with how to check it. No log line: the line says it."""
    from server.cli import doctor
    from server.insights.app.ops import UNOPENED_GAP
    from server.settings import settings

    client = _ConfigurationCH([_saved_row(monkeypatch, keys={})])
    _keyless_environment(monkeypatch, client)
    monkeypatch.setattr(settings, "jwt_secret", "another-signing-secret-of-32-chars")
    monkeypatch.setattr(doctor, "_doctor_egress", lambda: ((), False))

    assert doctor._doctor_models_served() == doctor._Served(False)
    lines = {n: (g, d) for n, g, d in doctor._problem_checks(doctor._doctor_problems())}
    grade, detail = lines["problem:embedder_key_missing"]
    assert grade == doctor.WARN
    assert "LOOM_JWT_SECRET does not open, so whether its embedder embeds is not checked" in detail
    assert not [r for r in caplog.records if "no longer decrypts" in r.getMessage()]
    _session_search_reads(monkeypatch, _SessionPartsCH())
    assert doctor._doctor_session_search_checks() == [
        ("session_search", doctor.WARN, f"{UNOPENED_GAP[0]} Fix: {UNOPENED_GAP[1]}")
    ]


@pytest.mark.doctor_models_read
@pytest.mark.parametrize("installed", [False, True], ids=["without-fastembed", "with-fastembed"])
def test_the_doctor_grades_a_saved_local_embedder_by_this_environments_fastembed(
    monkeypatch: pytest.MonkeyPatch, fastembed_installed: Callable[[bool], None], installed: bool
) -> None:
    """The package is the environment's: a saved configuration that serves a local model
    refuses to start without it, as the environment's local model does."""
    from server.cli import doctor
    from server.embedding.embedder import LocalExtraMissing, SavedEmbedder

    local = {"provider": "local", "model": "local:bge-base"}
    client = _ConfigurationCH([_saved_row(monkeypatch, embedding=local, keys={})])
    _keyless_environment(monkeypatch, client)
    fastembed_installed(installed)
    monkeypatch.setattr(doctor, "_doctor_egress", lambda: ((), False))

    reason = None if installed else LocalExtraMissing()
    assert doctor._doctor_models_served() == doctor._Served(
        False, SavedEmbedder("local:bge-base", reason)
    )
    lines = {n: g for n, g, _ in doctor._problem_checks(doctor._doctor_problems())}
    assert lines.get("problem:local_embedder_extra_missing") == (None if installed else doctor.FAIL)
    assert lines["problem:embedder_key_missing"] == doctor.WARN  # the environment's
    assert not client.connected


@pytest.mark.doctor_models_read
def test_a_saved_configuration_the_gateway_refuses_is_graded_as_the_server_holds_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The server does not apply a saved configuration the gateway check refuses: it keeps
    the environment's settings, holds model work and starts without the embedder check.
    The doctor grades it so: `model_configuration_refused` fails, and the saved
    embedder's missing key does not, as no boot refuses it."""
    from server.cli import doctor
    from server.settings import settings

    client = _ConfigurationCH([_saved_row(monkeypatch, keys={})])
    _keyless_environment(monkeypatch, client)
    monkeypatch.setattr(doctor, "_doctor_egress", lambda: ((), False))
    monkeypatch.setattr(
        type(settings),
        "gateway_refusal",
        lambda self, values, **_: "the embedder is off the gateway",
    )

    assert doctor._doctor_models_served() == doctor._Served(
        True, refused="the embedder is off the gateway"
    )
    lines = {n: (g, d) for n, g, d in doctor._problem_checks(doctor._doctor_problems())}
    grade, detail = lines["problem:model_configuration_refused"]
    assert grade == doctor.FAIL
    assert "A server that reads it refuses every data-plane request" in detail
    assert "on this server" not in detail  # the doctor is not a server
    grade, detail = lines["problem:embedder_key_missing"]
    assert grade == doctor.WARN and "(model_configuration_refused)" in detail


@pytest.mark.doctor_models_read
@pytest.mark.parametrize(
    ("model", "key"),
    [
        ("text-embedding-3-large", ""),
        ("fake-ngram-384", ""),
        ("text-embedding-3-large", "sk-env-not-real"),
    ],
    ids=["no-key", "fake", "embeds"],
)
def test_the_session_line_names_the_hold_of_a_configuration_the_gateway_refuses(
    monkeypatch: pytest.MonkeyPatch, model: str, key: str
) -> None:
    """Fails when the doctor's session line names the environment's embedder, or passes
    search by meaning, while the gateway check refuses the saved configuration: a server
    then holds model work whatever that embedder is, so the line names
    `model_configuration_refused` and gives that problem's fix."""
    from server.cli import doctor
    from server.embedding import embedder
    from server.settings import settings

    client = _ConfigurationCH([_saved_row(monkeypatch, keys={})])
    _keyless_environment(monkeypatch, client)
    monkeypatch.setattr(settings, "embedding_model", model)
    if key:
        monkeypatch.setenv("OPENAI_API_KEY", key)
    monkeypatch.setattr(doctor, "_doctor_egress", lambda: ((), False))
    monkeypatch.setattr(
        type(settings),
        "gateway_refusal",
        lambda self, values, **_: "the embedder is off the gateway",
    )

    assert doctor._doctor_models_served().refused == "the embedder is off the gateway"
    problems = {n: (g, d) for n, g, d in doctor._problem_checks(doctor._doctor_problems())}
    is_fake = embedder.embedder_is_fake  # the real one, which the reads replace
    _session_search_reads(monkeypatch, _SessionPartsCH())
    monkeypatch.setattr(embedder, "embedder_is_fake", is_fake)

    [(name, grade, line)] = doctor._doctor_session_search_checks()
    assert (name, grade) == ("session_search", doctor.WARN)
    detail, fix = line.split(" Fix: ", 1)
    assert detail == (
        "unavailable: session search by meaning — the configuration saved in Settings → "
        "Models & keys is not applied, and model work is held (model_configuration_refused)"
    )
    refused_grade, refused = problems["problem:model_configuration_refused"]
    assert refused_grade == doctor.FAIL
    assert fix == refused.split(" Fix: ", 1)[1]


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

    assert doctor._doctor_models_served() == doctor._Served(True)
    lines = {name: g for name, g, _ in doctor._problem_checks(doctor._doctor_problems())}
    assert lines["problem:embedder_key_missing"] == doctor.FAIL
    assert not client.connected


@pytest.mark.parametrize(
    ("model", "key"),
    [
        ("fake-ngram-384", ""),
        ("text-embedding-3-large", ""),
        ("local", ""),
        ("text-embedding-3-large", "sk-test-not-real"),
    ],
    ids=["fake", "no-key", "no-fastembed", "embeds"],
)
def test_unmarked_tests_stub_only_the_saved_configuration_read(
    monkeypatch: pytest.MonkeyPatch,
    fastembed_installed: Callable[[bool], None],
    model: str,
    key: str,
) -> None:
    """Without `doctor_models_read`, `_doctor_models_served` runs as in production and only
    the read it asks for answers "not read", whatever the environment's embedder is.
    Fails when the stub is gone: the real read would take a client."""
    from server.cli import doctor
    from server.settings import settings
    from tests.unit.conftest import DOCTOR_MODELS_UNREAD

    taken: list[bool] = []
    monkeypatch.setattr(settings, "ch_host", "clickhouse.invalid")
    monkeypatch.setattr("server.core.ch.get_client", lambda: taken.append(True))
    monkeypatch.setattr(settings, "embedding_model", model)
    monkeypatch.setattr(settings, "embedding_provider", "")
    monkeypatch.setenv("OPENAI_API_KEY", key)
    monkeypatch.setattr("server.llm.gateway.keyless", lambda: False)
    fastembed_installed(False)

    assert hasattr(doctor._doctor_models_served, "cache_clear")  # the real, cached function
    assert doctor._doctor_saved_configurations() == DOCTOR_MODELS_UNREAD
    assert doctor._doctor_models_served() == doctor._Served(None, unread=DOCTOR_MODELS_UNREAD)
    assert taken == []


_READ_REFUSED = DatabaseError(
    "HTTPDriver received ClickHouse error code 497\n"
    "Code: 497. DB::Exception: default: Not enough privileges. (ACCESS_DENIED)"
)


@pytest.mark.doctor_models_read
@pytest.mark.parametrize(
    ("ch_host", "read_error", "unread"),
    [
        ("", None, "LOOM_CH_HOST is not set"),
        ("localhost", None, _UNREAD),
        (
            "localhost",
            _READ_REFUSED,
            "DatabaseError: HTTPDriver received ClickHouse error code 497 Code: 497. "
            "DB::Exception: default: Not enough privileges. (ACCESS_DENIED)",
        ),
        # A malformed LOOM_PG_DSN: the driver quotes part of the password.
        ("localhost", ValueError("invalid literal for int() with base 10: 'se'"), "ValueError"),
        ("localhost", ConnectionResetError(), "ConnectionResetError"),
    ],
    ids=["no-clickhouse", "clickhouse-down", "read-refused", "driver-text", "no-message"],
)
def test_the_doctor_says_why_it_cannot_tell_whether_a_saved_configuration_serves(
    monkeypatch: pytest.MonkeyPatch, ch_host: str, read_error: Exception | None, unread: str
) -> None:
    """Fails when the doctor drops why it could not read the saved configurations, which
    the problem line and the session line print: no ClickHouse host, a connection that
    fails, or a configuration read the store refuses, on one line. Another error prints
    its type alone, as its text may quote a setting's value, and an error with no message
    never prints the read's bound, which only a read that does not answer reaches."""
    from server.cli import doctor
    from server.settings import settings

    connect_error = None if read_error else OSError("clickhouse down")
    client = _ConfigurationCH([], connect_error=connect_error, read_error=read_error)
    _keyless_environment(monkeypatch, client)
    monkeypatch.setattr(settings, "ch_host", ch_host)

    assert doctor._doctor_models_served() == doctor._Served(None, unread=unread)
    assert len(client.sql) == (1 if read_error else 0)
    assert not client.connected


@pytest.mark.doctor_models_read
def test_a_read_of_the_saved_configurations_that_does_not_answer_says_so(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A read past the bound prints the bound, the only place the doctor states it."""
    from server.cli import doctor

    client = _ConfigurationCH([])
    _keyless_environment(monkeypatch, client)

    async def query_all(sql: str, params: Any = None) -> list[dict[str, Any]]:
        await asyncio.sleep(1)
        return []

    monkeypatch.setattr(client, "query_all", query_all)
    monkeypatch.setattr(doctor, "_SAVED_CONFIGURATIONS_READ_S", 0.01)

    assert doctor._doctor_models_served() == doctor._Served(
        None, unread="TimeoutError: no answer within 0.01 s"
    )
    assert not client.connected


@pytest.mark.doctor_models_read
@pytest.mark.parametrize("model", ["text-embedding-3-large", "fake-ngram-384", "local"])
def test_the_doctor_reads_the_saved_configurations_once_whatever_the_environments_embedder(
    monkeypatch: pytest.MonkeyPatch, fastembed_installed: Callable[[bool], None], model: str
) -> None:
    """`--json` builds the problem list twice, and the saved embedder replaces the
    environment's whatever that is, one that embeds included: a saved configuration
    without its key refuses the boot there too."""
    from server.cli import doctor
    from server.settings import settings

    client = _ConfigurationCH([_saved_row(monkeypatch)])
    _keyless_environment(monkeypatch, client)
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test-not-real")
    monkeypatch.setattr(settings, "embedding_model", model)
    fastembed_installed(True)

    assert [doctor._doctor_models_served().models_served for _ in range(2)] == [False, False]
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

    client = _ConfigurationCH([_saved_row(monkeypatch)], authority=_POSTGRES_RECORD)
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

    assert doctor._doctor_models_served().models_served is served
    assert checked == [client]
    assert [s if s == "postgres" else "clickhouse" for s in client.sql] == [read]
    assert not client.connected


@pytest.mark.doctor_models_read
@pytest.mark.parametrize(
    ("failure", "unread"),
    [
        ("unavailable", "PostgresUnavailableError: Postgres did not answer"),
        ("malformed-dsn", "ValueError"),
    ],
    ids=["postgres-down", "malformed-dsn"],
)
def test_under_postgres_a_read_that_fails_there_says_why_without_the_dsn(
    monkeypatch: pytest.MonkeyPatch, failure: str, unread: str
) -> None:
    """The operator sees why the Postgres read of the saved configurations failed: Loom's
    own text for a Postgres that does not answer, and the type alone for the driver's
    error on a malformed LOOM_PG_DSN, whose text quotes part of the password."""
    from server.cli import doctor
    from server.core import mode_steps, pg, pg_profile

    client = _ConfigurationCH([_saved_row(monkeypatch)], authority=_POSTGRES_RECORD)
    _keyless_environment(monkeypatch, client)

    async def check_configured(ch: Any) -> None:
        return None

    async def open_steps(steps: list[str]) -> list[str]:
        if failure == "unavailable":
            raise pg.PostgresUnavailableError("Postgres did not answer")
        raise ValueError("invalid literal for int() with base 10: 'se'")

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_profile, "check_configured", check_configured)
    monkeypatch.setattr(mode_steps, "open_steps", open_steps)

    assert doctor._doctor_models_served() == doctor._Served(None, unread=unread)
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

    client = _ConfigurationCH([_saved_row(monkeypatch)], authority=authority)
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

    assert doctor._doctor_models_served() == doctor._Served(True)
    assert checked == []
    assert client.sql == []
    assert not client.connected


@pytest.mark.doctor_models_read
@pytest.mark.parametrize(
    ("authority", "unread"),
    [
        (
            DatabaseError("Code: 210. DB::NetException: Connection reset by peer. (NETWORK_ERROR)"),
            "DatabaseError: Code: 210. DB::NetException: Connection reset by peer. (NETWORK_ERROR)",
        ),
        (
            {"authority": "clickhouse", "epoch": 1, "deployment_id": "d1"},
            "AuthorityMismatch: this deployment's memory authority is clickhouse (epoch 1)",
        ),
        (
            {"authority": "migrating", "epoch": 2, "deployment_id": "d1"},
            "AuthorityMismatch: ",
        ),
    ],
    ids=["record-unread", "clickhouse-record", "migrating-record"],
)
def test_under_postgres_an_authority_record_the_doctor_cannot_use_is_not_read_as_none(
    monkeypatch: pytest.MonkeyPatch, authority: Exception | dict[str, Any], unread: str
) -> None:
    """Only a missing record or table means no boot saved anything. A record read that
    fails, or one naming another authority, cannot say whether a configuration serves:
    the line warns, naming why, and no configuration is read."""
    from server.cli import doctor
    from server.core import pg

    client = _ConfigurationCH([_saved_row(monkeypatch)], authority=authority)
    _keyless_environment(monkeypatch, client)
    monkeypatch.setattr(pg, "enabled", lambda: True)

    served = doctor._doctor_models_served()
    assert served.models_served is None and served.unread.startswith(unread)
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


@pytest.mark.doctor_models_read
def test_the_doctor_prints_each_session_search_gap_with_its_fix(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when `loom doctor` leaves out a gap in past-session search that `ops.health`
    reports (the extraction worker off, old parts without the text indexes), prints one
    without its fix, or grades one other than WARN. No configuration is saved."""
    from server.cli import doctor
    from server.cli.doctor import _cmd_doctor
    from server.insights.app.ops import SESSION_BUILD_COMMANDS
    from server.knowledge.domain.session_refs import GAP_EXTRACTION_OFF
    from server.settings import settings

    monkeypatch.setattr(doctor, "_doctor_saved_configurations", lambda: [])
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


def _configurations(monkeypatch: pytest.MonkeyPatch, kind: str) -> list[dict[str, Any]] | str:
    """What the doctor's read of the saved configurations answers for `kind`: none saved;
    a saved OpenAI embedder with its key, or without it; one sealed under another
    LOOM_JWT_SECRET than this environment's; or not read."""
    from server.settings import settings

    if kind == "unread":
        return _UNREAD
    if kind == "none":
        return []
    rows = [_saved_row(monkeypatch, keys={} if kind == "lacks-the-key" else None)]
    if kind == "unopened":
        monkeypatch.setattr(settings, "jwt_secret", "another-signing-secret-of-32-chars")
    return rows


@pytest.mark.parametrize(
    ("model", "configuration", "problem", "grade", "session"),
    [
        ("fake-ngram-384", "none", "fake_embedder", "WARN", "gap"),
        ("fake-ngram-384", "holds-the-key", "fake_embedder", "WARN", "by-meaning"),
        ("fake-ngram-384", "lacks-the-key", "embedder_key_missing", "FAIL", "saved-gap"),
        ("fake-ngram-384", "unread", "fake_embedder", "WARN", "not-checked"),
        ("text-embedding-3-large", "none", "embedder_key_missing", "FAIL", "gap"),
        ("local", "none", "local_embedder_extra_missing", "FAIL", "gap"),
        ("text-embedding-3-large", "holds-the-key", "embedder_key_missing", "WARN", "by-meaning"),
        ("text-embedding-3-large", "lacks-the-key", "embedder_key_missing", "FAIL", "saved-gap"),
        ("text-embedding-3-large", "unopened", "embedder_key_missing", "WARN", "unopened"),
        ("text-embedding-3-large", "unread", "embedder_key_missing", "WARN", "not-checked"),
    ],
    ids=[
        "fake-served",
        "fake-saved",
        "fake-saved-without-its-key",
        "fake-unread",
        "no-key-served",
        "no-fastembed-served",
        "no-key-saved",
        "no-key-saved-without-its-key",
        "no-key-saved-unopened",
        "no-key-unread",
    ],
)
def test_the_doctors_session_line_for_the_embedder_follows_which_configuration_serves(
    monkeypatch: pytest.MonkeyPatch,
    fastembed_installed: Callable[[bool], None],
    model: str,
    configuration: str,
    problem: str,
    grade: str,
    session: str,
) -> None:
    """Fails when the doctor's session line says "by meaning" beside an embedder problem
    for the same cause, when a gap gives a fix other than its problem line's, when the
    fake's line is a gap where a saved configuration serves instead, or when a saved
    configuration that holds no key for its embedder passes. `configuration` is what the
    read of the saved configurations answers."""
    from server.cli import doctor
    from server.embedding import embedder
    from server.insights.app.ops import UNOPENED_GAP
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
    rows = _configurations(monkeypatch, configuration)
    asked: list[bool] = []

    def read() -> list[dict[str, Any]] | str:
        asked.append(True)
        return rows

    monkeypatch.setattr(doctor, "_doctor_saved_configurations", read)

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
            f"could not be read: {_UNREAD} Fix: see the problem:{problem} line",
        ),
        "unopened": (doctor.WARN, f"{UNOPENED_GAP[0]} Fix: {UNOPENED_GAP[1]}"),
    }
    if session in ("gap", "saved-gap"):
        [(name, line_grade, line)] = lines
        assert (name, line_grade) == ("session_search", doctor.WARN)
        assert line.startswith("unavailable: session search by meaning — ")
        assert line.endswith(f" Fix: {fix}")
        assert "sets LOOM_EMBEDDING_MODEL" not in line
        saved = "the configuration saved in Settings → Models & keys serves text-embedding-3-large"
        assert (saved in line) == (session == "saved-gap")
    else:
        assert lines == [("session_search", *expected[session])]
    if problem == "fake_embedder" and configuration == "none":
        assert fix == embedder.FAKE_EMBEDDER_FIX


@pytest.mark.doctor_models_read
def test_session_search_with_no_gap_is_one_pass_line_and_an_unread_one_a_warn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a deployment with every part of session search and no saved
    configuration prints anything but one PASS line, when one whose saved configurations
    the doctor cannot read passes search by meaning, or when parts the doctor cannot read,
    or a ClickHouse that refuses the connection, fail the doctor's exit code or crash it."""
    from server.cli import doctor
    from server.insights.app.ops import UNREAD_REPAIR

    monkeypatch.setattr(doctor, "_doctor_saved_configurations", lambda: [])
    _session_search_reads(monkeypatch, _SessionPartsCH())
    assert doctor._doctor_session_search_checks() == [
        (
            "session_search",
            doctor.PASS,
            "session search reads recorded and kept turns by words and by meaning",
        )
    ]
    doctor._doctor_models_served.cache_clear()
    monkeypatch.setattr(doctor, "_doctor_saved_configurations", lambda: _UNREAD)
    assert doctor._doctor_session_search_checks() == [
        (
            "session_search",
            doctor.WARN,
            "not checked: session search by meaning — which model configuration serves "
            f"could not be read: {_UNREAD} Fix: {UNREAD_REPAIR}",
        )
    ]
    doctor._doctor_models_served.cache_clear()
    monkeypatch.setattr(doctor, "_doctor_saved_configurations", lambda: [])
    _session_search_reads(monkeypatch, _SessionPartsCH(fails=True))
    [(name, grade, detail)] = doctor._doctor_session_search_checks()
    assert (name, grade) == ("session_search", doctor.WARN)
    assert "Fix: check SELECT on loom.conversations, loom.memory_evidence" in detail
    _session_search_reads(monkeypatch, _SessionPartsCH(), refused=True)
    assert doctor._doctor_session_search_checks() == [
        ("session_search", doctor.WARN, "not checked: ConnectionRefusedError: refused")
    ]

    async def reset(*_a: Any, **_k: Any) -> None:
        raise ConnectionResetError()

    monkeypatch.setattr(doctor, "connect_declared", reset)  # no message: no bound either
    assert doctor._doctor_session_search_checks() == [
        ("session_search", doctor.WARN, "not checked: ConnectionResetError")
    ]

    async def driver(*_a: Any, **_k: Any) -> None:
        raise ValueError("invalid literal for int() with base 10: 'se'")

    monkeypatch.setattr(doctor, "connect_declared", driver)  # as the configuration read
    assert doctor._doctor_session_search_checks() == [
        ("session_search", doctor.WARN, "not checked: ValueError")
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
