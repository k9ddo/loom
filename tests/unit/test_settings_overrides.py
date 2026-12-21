"""A live setting takes a deployment-wide override stored in loom.runtime_overrides:
the writing process applies it at once, every other one on its next refresh, and
clearing it puts back the value each process started with."""

from __future__ import annotations

import argparse
import json
import os
import time
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from server.core import runtime_overrides as ro
from server.core import settings_overrides as so
from server.core.errors import ValidationError, register_exception_handler
from server.settings import settings
from tests.unit.code_fixtures import assert_linear

LIVE = "memory_ask_recency_weight"
LIVE_TEXT = "memory_search_fanout_kinds"


@pytest.fixture(autouse=True)
def _fresh(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(so, "_applied", {})
    monkeypatch.setattr(so, "_started_with", {})
    monkeypatch.setattr(so, "_derived", set())
    monkeypatch.setattr(so, "_warned", set())
    monkeypatch.setattr(so, "_left_out", {})
    monkeypatch.setattr(so, "_assigned", {})
    monkeypatch.setattr(settings, LIVE, settings.__class__.model_fields[LIVE].default)


@pytest.fixture
def stored(monkeypatch: pytest.MonkeyPatch) -> dict[tuple[str, ...], Any]:
    """loom.runtime_overrides' `setting` rows as `put`, `clear` and `load` see them."""
    rows: dict[tuple[str, ...], Any] = {}

    async def put(
        kind: str, key: tuple[str, ...], value: Any, *, ch: Any = None, default: Any = None
    ) -> None:
        assert kind == so.KIND
        rows[key] = value

    async def clear(
        kind: str, key: tuple[str, ...], *, ch: Any = None, default: Any = None
    ) -> None:
        rows.pop(key, None)

    async def load(*, ch: Any = None) -> ro.Snapshot:
        return {so.KIND: dict(rows)}

    monkeypatch.setattr(ro, "put", put)
    monkeypatch.setattr(ro, "clear", clear)
    monkeypatch.setattr(ro, "load", load)
    return rows


async def test_change_stores_the_validated_value_and_applies_it_here(stored: dict) -> None:
    before, row = await so.change(LIVE, "0.5")
    assert before is not None and (before["value"], before["source"]) == (0.2, "default")
    assert stored == {(LIVE,): 0.5}
    assert settings.memory_ask_recency_weight == 0.5
    assert row is not None and (row["value"], row["source"]) == (0.5, "override")
    before, row = await so.change(LIVE, clear=True)
    assert before is not None and (before["value"], before["source"]) == (0.5, "override")
    assert stored == {}
    assert settings.memory_ask_recency_weight == 0.2
    assert row is not None and row["source"] == "default"


async def test_the_value_before_is_the_stored_override_not_this_process_view(
    stored: dict,
) -> None:
    stored[(LIVE,)] = 0.35  # set through another process, not adopted here yet
    before, _ = await so.change(LIVE, 0.4)
    assert before is not None and (before["value"], before["source"]) == (0.35, "override")


async def test_a_setting_read_at_startup_takes_no_override(stored: dict) -> None:
    with pytest.raises(ValidationError, match="read once at startup"):
        await so.change("ch_host", "elsewhere")
    with pytest.raises(ValidationError, match="no setting is named"):
        await so.change("no_such_setting", 1)
    assert stored == {}


@pytest.mark.parametrize("name", ["knowledge_chunk_size", "knowledge_chunk_stride"])
async def test_a_chunk_size_or_stride_is_no_setting(stored: dict, name: str) -> None:
    # Chunks are sized by the knowledge_window_* settings alone.
    with pytest.raises(ValidationError, match="no setting is named"):
        await so.change(name, 1000)
    assert stored == {}


async def test_a_value_the_field_refuses_is_not_stored(stored: dict) -> None:
    with pytest.raises(ValidationError, match="greater than or equal to 1"):
        await so.change("memory_ask_synth_max_tokens_ceiling", 0)  # ge=1
    with pytest.raises(ValidationError, match="not 'nonsense'"):
        await so.change("memory_search_default_mode", "nonsense")
    assert stored == {}


async def test_reset_needs_a_stored_override(stored: dict) -> None:
    with pytest.raises(ValidationError, match="no override to reset"):
        await so.change("ch_host", clear=True)
    with pytest.raises(ValidationError, match="no override to reset"):
        await so.change(LIVE, clear=True)


async def test_reset_removes_the_override_of_a_setting_this_build_lacks(stored: dict) -> None:
    stored[("retired_setting",)] = 3
    assert await so.change("retired_setting", clear=True) == (None, None)
    assert stored == {}


async def test_reset_removes_a_stored_row_of_a_setting_read_at_startup(stored: dict) -> None:
    host = settings.ch_host
    stored[("ch_host",)] = "elsewhere"  # left by a build that read it live
    before, after = await so.change("ch_host", clear=True, expected=host)
    assert stored == {} and settings.ch_host == host
    assert before is not None and after is not None and before["value"] == after["value"]


def test_adopt_lays_the_table_over_this_process_and_restores_what_left_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, LIVE, 0.3)  # as this process's env set it
    so.adopt({so.KIND: {(LIVE,): 0.9}})
    assert settings.memory_ask_recency_weight == 0.9
    so.adopt({so.KIND: {(LIVE,): 0.7}})
    assert settings.memory_ask_recency_weight == 0.7
    so.adopt({})
    assert settings.memory_ask_recency_weight == 0.3
    assert so._applied == {} and so._started_with == {}


def test_adopt_skips_a_row_this_build_cannot_use(caplog: pytest.LogCaptureFixture) -> None:
    before = settings.ch_host
    so.adopt(
        {
            so.KIND: {
                ("ch_host",): "elsewhere",  # not live
                ("retired_setting",): 1,  # a field a later build removed
                ("memory_ask_synth_max_tokens_ceiling",): -1,  # out of range
                (LIVE,): 0.4,
            },
            ro.BUDGET_OP: {("memory.get",): 40},  # another kind: not a setting
        }
    )
    assert settings.ch_host == before and settings.memory_ask_recency_weight == 0.4
    assert len([r for r in caplog.records if "ignored" in r.message]) == 3
    so.adopt({so.KIND: {("ch_host",): "elsewhere", (LIVE,): 0.4}})
    assert len([r for r in caplog.records if "ignored" in r.message]) == 3  # said once


@pytest.fixture
def no_assistant(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("assistant_provider", "assistant_model", "local_llm_base_url"):
        monkeypatch.setattr(settings, name, settings.__class__.model_fields[name].default)


async def test_the_assistant_changes_live_under_its_startup_rules(
    stored: dict, no_assistant: None
) -> None:
    with pytest.raises(ValidationError, match="needs LOOM_ASSISTANT_MODEL"):
        await so.change("assistant_provider", "local")
    assert stored == {} and settings.assistant_provider == ""
    await so.change("assistant_model", "qwen3:4b")
    await so.change("assistant_provider", "local")
    await so.change("local_llm_base_url", "http://127.0.0.1:8080/v1")
    assert (settings.assistant_provider, settings.assistant_model) == ("local", "qwen3:4b")
    assert settings.local_llm_base_url == "http://127.0.0.1:8080/v1"
    with pytest.raises(ValidationError, match="needs LOOM_ASSISTANT_MODEL"):
        await so.change("assistant_model", "")
    # A reset puts back the started-with value, which is judged the same way.
    with pytest.raises(ValidationError, match="needs LOOM_ASSISTANT_MODEL"):
        await so.change("assistant_model", clear=True)
    assert ("assistant_model",) in stored and settings.assistant_model == "qwen3:4b"
    await so.change("assistant_provider", clear=True)
    await so.change("assistant_model", clear=True)
    assert stored.keys() == {("local_llm_base_url",)} and settings.assistant_model == ""


def test_adopt_judges_the_assistant_with_the_overrides_stored_beside_it(
    no_assistant: None, caplog: pytest.LogCaptureFixture
) -> None:
    """A restart reads the provider before the model it needs: both are taken."""
    so.adopt({so.KIND: {("assistant_provider",): "local", ("assistant_model",): "qwen3:4b"}})
    assert (settings.assistant_provider, settings.assistant_model) == ("local", "qwen3:4b")
    assert not [r for r in caplog.records if "ignored" in r.message]
    so.adopt({so.KIND: {("assistant_provider",): "local"}})  # the model's row cleared
    assert settings.assistant_provider == "" and settings.assistant_model == ""
    assert [r for r in caplog.records if "assistant_provider ignored" in r.message]


def test_adopt_takes_an_override_once_those_it_needs_are_taken(
    no_assistant: None, caplog: pytest.LogCaptureFixture
) -> None:
    """The set refuses as a whole (the URL never holds), and the provider, read before the
    model it needs, holds only once the model is taken: it is taken on a later round."""
    so.adopt(
        {
            so.KIND: {
                ("assistant_provider",): "local",
                ("assistant_model",): "qwen3:4b",
                ("local_llm_base_url",): "ftp://x",  # a str, refused by the gateway check
            }
        }
    )
    assert (settings.assistant_provider, settings.assistant_model) == ("local", "qwen3:4b")
    assert settings.local_llm_base_url == "http://localhost:11434/v1"
    ignored = [r.message for r in caplog.records if "ignored" in r.message]
    assert len(ignored) == 1 and "local_llm_base_url ignored" in ignored[0]
    assert "must be an http(s) URL" in ignored[0]


@pytest.mark.parametrize("first", ["assistant_provider", "assistant_model"])
def test_adopt_settles_overrides_that_conflict_by_name_not_by_read_order(
    first: str,
    no_assistant: None,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Each override holds alone over the started-with values, not both together: the same
    one wins however the table's rows come back."""
    monkeypatch.setattr(settings, "assistant_model", "qwen3:4b")  # as the environment set it
    rows = {("assistant_provider",): "local", ("assistant_model",): ""}
    read = dict(sorted(rows.items(), key=lambda item: item[0][0] != first))
    so.adopt({so.KIND: read})
    assert (settings.assistant_provider, settings.assistant_model) == ("", "")
    (ignored,) = [r.message for r in caplog.records if "ignored" in r.message]
    assert "assistant_provider ignored" in ignored


@pytest.fixture
def vertex(no_assistant: None, monkeypatch: pytest.MonkeyPatch) -> None:
    """A Vertex route, and a bare Gemini id as the environment's assistant model."""
    monkeypatch.setattr(settings, "vertex_project", "test-project")
    monkeypatch.setattr(settings, "vertex_location", "global")
    monkeypatch.setattr(settings, "assistant_model", "gemini-3.1-flash-lite")


async def test_a_live_provider_applies_the_model_its_validator_settles_on(
    stored: dict, vertex: None
) -> None:
    """Startup rewrites a Vertex assistant's model to its routed name, which is what Ask AI
    prices: a live provider change applies that name, and a reset puts both back."""
    await so.change("assistant_provider", "vertex")
    assert stored == {("assistant_provider",): "vertex"}
    assert (settings.assistant_provider, settings.assistant_model) == (
        "vertex",
        "vertex:gemini-3.1-flash-lite",
    )
    assert so.row("assistant_model")["source"] == "inferred"
    with pytest.raises(ValidationError, match="no override to reset"):
        await so.change("assistant_model", clear=True)
    # A model set live and reset again goes back to the name the provider settles on.
    await so.change("assistant_model", "gemini-3.5-flash-lite")
    assert settings.assistant_model == "vertex:gemini-3.5-flash-lite"
    await so.change("assistant_model", clear=True)
    assert settings.assistant_model == "vertex:gemini-3.1-flash-lite"
    await so.change("assistant_provider", clear=True)
    assert (settings.assistant_provider, settings.assistant_model) == (
        "",
        "gemini-3.1-flash-lite",
    )
    assert so._applied == {} and so._started_with == {} and stored == {}


async def test_a_live_model_is_stored_as_written_and_routed_only_while_vertex_serves(
    stored: dict, vertex: None
) -> None:
    """The override holds what the operator wrote: the routed name is the provider's, so a
    model set under Vertex and kept after the provider's reset is the bare id again."""
    await so.change("assistant_provider", "vertex")
    await so.change("assistant_model", "gemini-3.5-flash-lite")
    assert stored[("assistant_model",)] == "gemini-3.5-flash-lite"
    assert settings.assistant_model == "vertex:gemini-3.5-flash-lite"
    await so.change("assistant_provider", clear=True)
    assert (settings.assistant_provider, settings.assistant_model) == (
        "",
        "gemini-3.5-flash-lite",
    )


def test_adopt_applies_the_model_a_stored_provider_settles_on(vertex: None) -> None:
    for _ in range(2):  # a second adopt finds the routed name in force and keeps it
        so.adopt({so.KIND: {("assistant_provider",): "vertex"}})
        assert (settings.assistant_provider, settings.assistant_model) == (
            "vertex",
            "vertex:gemini-3.1-flash-lite",
        )
    # Taken a round at a time when the set refuses as a whole (the URL never holds).
    so.adopt({so.KIND: {("assistant_provider",): "vertex", ("local_llm_base_url",): "ftp://x"}})
    assert settings.assistant_model == "vertex:gemini-3.1-flash-lite"
    so.adopt({})
    assert (settings.assistant_provider, settings.assistant_model) == (
        "",
        "gemini-3.1-flash-lite",
    )
    assert so._applied == {} and so._started_with == {}


@pytest.fixture
def settings_file(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> Any:
    """LOOM_SETTINGS_FILE pointed at a file after `settings` loaded."""
    path = tmp_path / "loom.yaml"
    path.write_text("version: 1\nsettings: {}\n")
    monkeypatch.setenv("LOOM_SETTINGS_FILE", str(path))
    return path


async def test_a_check_reads_no_source_again(
    stored: dict, no_assistant: None, settings_file: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """A change and adopt judge the values in force, not the settings file as it is now."""
    settings_file.unlink()
    await so.change(LIVE, 0.5)
    assert settings.memory_ask_recency_weight == 0.5
    with pytest.raises(ValidationError, match="needs LOOM_ASSISTANT_MODEL"):
        so.check("assistant_provider", "local")
    so.adopt({so.KIND: {("assistant_provider",): "local", ("assistant_model",): "qwen3:4b"}})
    assert (settings.assistant_provider, settings.assistant_model) == ("local", "qwen3:4b")
    assert not [r for r in caplog.records if "ignored" in r.message]


def test_a_check_logs_nothing_about_the_settings_file(
    settings_file: Any, caplog: pytest.LogCaptureFixture
) -> None:
    settings_file.write_text("version: 1\nsettings:\n  no_such_setting: 1\n")
    so.check(LIVE, 0.3)
    so.adopt({so.KIND: {(LIVE,): 0.4}})
    assert settings.memory_ask_recency_weight == 0.4
    assert not caplog.records


def test_adopt_of_no_override_builds_no_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    def build(values: Any) -> Any:
        raise AssertionError("a settings object was built")

    monkeypatch.setattr(settings.__class__, "validated", build)
    so.adopt({})
    so.adopt({so.KIND: {}})


async def test_a_base_that_does_not_hold_is_named_not_the_change(
    stored: dict, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Settings in force that the startup rules refuse, whatever made them so, refuse every
    change and every stored override, and the refusal names them, not the setting changed."""
    monkeypatch.setattr(settings, "assistant_provider", "local")
    monkeypatch.setattr(settings, "assistant_model", "")
    with pytest.raises(ValidationError, match="the settings in force do not hold") as refused:
        await so.change(LIVE, 0.5)
    assert "needs LOOM_ASSISTANT_MODEL" in refused.value.message
    assert stored == {} and settings.memory_ask_recency_weight == 0.2


def test_a_base_that_does_not_hold_keeps_each_override_its_field_takes(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Settings that refuse with no override at all cannot judge the stored set: adopt takes
    each override its field takes, as an override may restrict, says so once, and a change
    stays refused."""
    monkeypatch.setattr(settings, "assistant_provider", "local")
    monkeypatch.setattr(settings, "assistant_model", "")
    for _ in range(2):
        so.adopt({so.KIND: {(LIVE,): 0.4, ("memory_ask_synth_max_tokens_ceiling",): -1}})
    assert settings.memory_ask_recency_weight == 0.4
    held = [r.message for r in caplog.records if "do not hold" in r.message]
    assert len(held) == 1 and "needs LOOM_ASSISTANT_MODEL" in held[0]
    assert len([r for r in caplog.records if "ignored" in r.message]) == 1  # the -1, once
    with pytest.raises(ValidationError, match="the settings in force do not hold"):
        so.check(LIVE, 0.5)


async def test_a_live_url_carries_no_credential(stored: dict, no_assistant: None) -> None:
    """A live value is stored, audited and named in refusals: a credential stays in the
    environment."""
    long_token = "s3cret" + "x" * 2000
    for url in (
        "http://user:s3cret@127.0.0.1:8080/v1",
        "https://:s3cret@models.example",
        # A listed value sent back edited: its masked userinfo would go out as user ***.
        "http://***@models.example/v2",
        # A token past any bound on the userinfo's length.
        f"https://x:{long_token}@models.example/v1",
        # Unencoded in the password: a client may not parse the URL, but the text is a
        # secret the operator wrote, and the audit would keep it.
        "http://u:pa s3cret@models.example/v1",
        "http://user:p#s3cret@models.example/v1",
        "https://user:ab/cd+ef==@models.example/v1",
        "http://user:p?s3cret@models.example/v1",
        # A later URL whose scheme the span of an earlier one took.
        "a://b http://u:s3cret@models.example/v1",
        "x://ahttp://u:s3cret@models.example/v1",
    ):
        with pytest.raises(ValidationError, match="in the environment") as refused:
            await so.change("local_llm_base_url", url)
        assert "s3cret" not in refused.value.message
    # Not only a leading one: a value that holds such a URL anywhere is refused too.
    with pytest.raises(ValidationError, match="in the environment") as refused:
        await so.change(LIVE_TEXT, "memory, see https://u:s3cret@models.example/v1")
    assert "s3cret" not in refused.value.message
    # A value of another type is checked as its JSON text.
    with pytest.raises(ValidationError, match="in the environment"):
        so.check_field("extraction_defer_agents", ["http://u:s3cret@models.example"])
    assert stored == {} and settings.local_llm_base_url == "http://localhost:11434/v1"
    await so.change("local_llm_base_url", "http://127.0.0.1:8080/v1?user=a")
    assert settings.local_llm_base_url == "http://127.0.0.1:8080/v1?user=a"


@pytest.mark.parametrize(
    ("value", "shown"),
    [
        ("http://user:s3cret@[::1]:8080/v1", "http://***@[::1]:8080/v1"),
        ("http://us%40er:s3%2Fcret@host/v1", "http://***@host/v1"),
        ("http://user:p@ss@host/v1", "http://***@host/v1"),
        ("https://x:" + "t" * 2000 + "@gw.example/v1", "https://***@gw.example/v1"),
        ("http://u:pa ss@h/v1", "http://***@h/v1"),
        # Unencoded in the password: the refusal counts them, so the display hides them too.
        ("http://user:p#s3cret@h/v1", "http://***@h/v1"),
        ("http://user:p?s3cret@h/v1", "http://***@h/v1"),
        (
            "http://u:p?s3cret@h/v1, see https://docs.example/a",
            "http://***@h/v1, see https://docs.example/a",
        ),
        ("a://b http://u:s3cret@h/v1", "a://b http://***@h/v1"),
        ("not 'https://a:b@h/x', nor ftp://c@d", "not 'https://***@h/x', nor ftp://***@d"),
        ("https://user:ab/cd+ef==@h/v1", "https://***@h/v1"),
        # An `@` later in the URL is masked too: it hides more, never less.
        ("http://host/v1?user=a@b", "http://***@b"),
        # The second span reads what the first left, so the mask runs past the `b@` a
        # refusal counts.
        ("//a/b@c d@e/f", "//***@e/f"),
        ("see http://host/v1 or bob@example.org", "see http://host/v1 or bob@example.org"),
        ("user@host, mailto:a@b", "user@host, mailto:a@b"),
    ],
)
def test_a_url_is_starred_at_least_up_to_an_at_after_its_slashes(value: str, shown: str) -> None:
    assert so._redacted(value) == shown


@pytest.mark.parametrize(
    ("unit", "shown"),
    [
        *((u, u) for u in ["a", "a://", "a://b:", "+", "a:/", "a://?", "a:// ", "a@"]),
        ("//@ ", "//***@ "),
        ("a://b@c ", "a://***@c "),
    ],
)
def test_redaction_takes_linear_time(unit: str, shown: str) -> None:
    """Text a caller sends is redacted: no shape of it costs more than linear time."""

    def cost(size: int) -> float:
        count = size // len(unit)
        started = time.process_time()
        assert so._redacted(unit * count) == shown * count
        assert so._has_url_at(unit * count) == (shown != unit)
        return time.process_time() - started

    assert_linear(cost, 25_000, 100_000, floor=0.05)


async def test_a_change_may_expect_the_value_it_was_shown(
    stored: dict, no_assistant: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The dashboard and the CLI send back as `expected` the value a listing showed, with
    a URL's userinfo as ***: it matches the value in force it was shown for, and no other."""
    name = "local_llm_base_url"
    monkeypatch.setattr(settings, name, "http://user:s3cret@models.example/v1")
    shown = so.row(name)["value"]
    with pytest.raises(so.SettingMovedError):
        await so.change(name, "http://127.0.0.1:8080/v1", expected="http://***@other.example/v1")
    await so.change(name, "http://127.0.0.1:8080/v1", expected=shown)
    assert settings.local_llm_base_url == "http://127.0.0.1:8080/v1"
    # Shown again once an override set the same host without userinfo, the masked value is
    # stale: it was the environment's.
    await so.change(name, "http://models.example/v1")
    with pytest.raises(so.SettingMovedError):
        await so.change(name, "http://127.0.0.1:8080/v1", expected=shown)
    assert settings.local_llm_base_url == "http://models.example/v1"


@pytest.mark.parametrize(
    ("environment", "shown"),
    [
        # Masked through the unencoded `/` in its password.
        ("https://user:ab/cd+ef==@models.example/v1", "https://***@models.example/v1"),
        # Masked past a URL with no userinfo, to the `@` in its query.
        ("http://host/v1?user=a@b", "http://***@b"),
    ],
)
async def test_a_change_may_expect_a_value_masked_past_its_userinfo(
    stored: dict,
    no_assistant: None,
    monkeypatch: pytest.MonkeyPatch,
    environment: str,
    shown: str,
) -> None:
    """A listing may mask more of an environment's URL than its userinfo: the value shown
    still matches as `expected`."""
    name = "local_llm_base_url"
    monkeypatch.setattr(settings, name, environment)
    assert so.row(name)["value"] == shown
    await so.change(name, "http://127.0.0.1:8080/v1", expected=shown)
    assert settings.local_llm_base_url == "http://127.0.0.1:8080/v1"


async def test_a_url_credential_from_the_environment_is_never_shown(
    stored: dict, no_assistant: None, audits: list, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The environment may give a live URL its userinfo: listings, the audit (so the history
    too) and refusals show it as ***."""
    from server.insights.api.models_cell_admin import CellSettingsListInput
    from server.insights.app import cell_admin_actions, settings_changes

    name = "local_llm_base_url"
    monkeypatch.setattr(settings, name, "http://user:s3cret@models.example/v1")
    await settings_changes.change(name, "http://127.0.0.1:8080/v1", actor="cli:ops")
    await settings_changes.change(name, clear=True, actor="cli:ops")
    shown = "http://***@models.example/v1"
    set_, reset = [kw["subject"] for _, kw in audits]
    assert (set_["previous"], reset["value"]) == (shown, shown)
    assert so.row(name)["value"] == shown
    context = {
        "version": 1,
        "expected_cell": "alpha",
        "expected_deployment_id": "deploy-alpha",
        "expected_bot": "automation-alpha",
        "run_id": "a046002d-c888-4b54-852b-167f1cb8a443",
        "attempt": 1,
        "command_digest": "1" * 64,
    }
    listed = await cell_admin_actions.settings_list(
        CellSettingsListInput(context=context, prefix=name)
    )
    assert [s["value"] for s in listed["settings"] if s["name"] == name] == [shown]
    assert "s3cret" not in repr((audits, so.rows(), listed))
    # A reset refused names the started-with value it would put back, never its userinfo.
    gateway = {
        "inference_gateway_required": True,
        "inference_gateway_hosts": "gw.example",
        "openai_base_url": "https://gw.example/v1",
        "anthropic_base_url": "https://gw.example",
        "llm_provider": "local",
    }
    await so.change(name, "https://gw.example/v1")
    for field, value in gateway.items():
        monkeypatch.setattr(settings, field, value)
    with pytest.raises(ValidationError, match="LOOM_INFERENCE_GATEWAY_HOSTS") as refused:
        await so.change(name, clear=True)
    assert shown in refused.value.message and "s3cret" not in refused.value.message


@pytest.fixture
def outbound_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    """The three outbound host settings as a process with none of them set starts."""
    for name in ("outbound_hosts_mode", "outbound_hosts_allowlist", "outbound_hosts_implicit"):
        monkeypatch.setattr(settings, name, settings.__class__.model_fields[name].default)


async def test_the_implicit_listing_stays_off_while_enforce_holds_no_list(
    stored: dict, outbound_defaults: None
) -> None:
    """enforce with an empty allowlist holds only beside the implicit listing off: the
    listing is neither reset nor set true (422) until the mode is reset or a host listed."""
    mode, implicit = "outbound_hosts_mode", "outbound_hosts_implicit"
    with pytest.raises(ValidationError, match="needs outbound_hosts_allowlist"):
        await so.change(mode, "enforce")
    await so.change(implicit, "false")
    await so.change(mode, "enforce")
    assert stored == {(implicit,): False, (mode,): "enforce"}
    for change in ({"clear": True}, {"value": "true"}):
        with pytest.raises(ValidationError, match="needs outbound_hosts_allowlist") as refused:
            await so.change(implicit, **change)
        assert refused.value.status_code == 422
        assert "set outbound_hosts_implicit=false" in refused.value.message
    assert stored == {(implicit,): False, (mode,): "enforce"}
    assert (settings.outbound_hosts_mode, settings.outbound_hosts_implicit) == ("enforce", False)
    # With a host listed the listing may be turned on again.
    await so.change("outbound_hosts_allowlist", "extractor")
    await so.change(implicit, clear=True)
    assert settings.outbound_hosts_implicit is True and (implicit,) not in stored
    for name in (mode, "outbound_hosts_allowlist"):
        await so.change(name, clear=True)
    assert stored == {}


def test_adopt_takes_enforce_with_no_list_only_beside_the_listing_off(
    outbound_defaults: None, caplog: pytest.LogCaptureFixture
) -> None:
    """A process that reads both rows applies both, in either order of the table; one that
    reads `enforce` alone, as a release that does not know the listing setting does, keeps
    the mode it started with and says so."""
    rows = {("outbound_hosts_mode",): "enforce", ("outbound_hosts_implicit",): False}
    so.adopt({so.KIND: rows})
    assert (settings.outbound_hosts_mode, settings.outbound_hosts_implicit) == ("enforce", False)
    so.adopt({so.KIND: dict(reversed(rows.items()))})
    assert (settings.outbound_hosts_mode, settings.outbound_hosts_implicit) == ("enforce", False)
    so.adopt({so.KIND: {("outbound_hosts_mode",): "enforce"}})
    assert (settings.outbound_hosts_mode, settings.outbound_hosts_implicit) == ("off", True)
    assert [
        r
        for r in caplog.records
        if "outbound_hosts_mode ignored" in r.message
        and "needs outbound_hosts_allowlist" in r.message
    ]


def test_an_override_left_out_is_named_until_an_adopt_takes_it(
    outbound_defaults: None, caplog: pytest.LogCaptureFixture
) -> None:
    """The log says a left-out row once; `ignored` says it after every adopt that leaves
    it out, with the rule, and no longer once the row holds or is gone."""
    mode, implicit = "outbound_hosts_mode", "outbound_hosts_implicit"
    assert so.ignored(mode) is None
    for _ in range(2):
        so.adopt({so.KIND: {(mode,): "enforce"}})
        why = so.ignored(mode)
        assert why is not None and why.startswith("outbound_hosts_mode: ")
        assert "needs outbound_hosts_allowlist" in why and why.endswith("not 'enforce'")
        assert so.ignored(implicit) is None
    assert len([r for r in caplog.records if "outbound_hosts_mode ignored" in r.message]) == 1
    so.adopt({so.KIND: {(mode,): "enforce", (implicit,): False}})
    assert so.ignored(mode) is None and settings.outbound_hosts_mode == "enforce"
    # A value this build's field refuses is left out by its own check.
    so.adopt({so.KIND: {(mode,): "block"}})
    assert "not 'block'" in (so.ignored(mode) or "") and settings.outbound_hosts_mode == "off"
    so.adopt({so.KIND: {}})
    assert so.ignored(mode) is None


def test_adopt_drops_an_override_startup_would_refuse(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A stored override once taken on its field alone is dropped, with a log line, when the
    settings in force refuse it as startup does."""
    from pydantic import ValidationError as PydanticValidationError

    gateway = {
        "inference_gateway_required": True,
        "inference_gateway_hosts": "gw.example",
        "openai_base_url": "https://gw.example/v1",
        "anthropic_base_url": "https://gw.example",
    }
    for name, value in gateway.items():
        monkeypatch.setattr(settings, name, value)
    name = "knowledge_search_rerank_default"
    monkeypatch.setattr(settings, name, "")
    so.adopt({so.KIND: {(name,): "builtin:cohere"}})
    assert settings.knowledge_search_rerank_default == ""
    refusal = "LOOM_INFERENCE_GATEWAY_REQUIRED refuses LOOM_KNOWLEDGE_SEARCH_RERANK_DEFAULT"
    assert [r for r in caplog.records if f"{name} ignored" in r.message and refusal in r.message]
    with pytest.raises(PydanticValidationError, match=refusal):
        settings.__class__(_env_file=None, **gateway, **{name: "builtin:cohere"})


def test_rows_say_where_each_value_came_from(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        "LOOM_MEMORY_ASK_SYNTH_BUDGET_RATIO=0.5\nLOOM_CH_HOST=from-file\nLOOM_CH_PORT=9\n"
        "LOOM_LOG_FORMAT=JSON\n"
    )
    yaml_file = tmp_path / "loom.yaml"
    yaml_file.write_text(
        "version: 1\nsettings:\n  memory_ask_synth_budget_ratio: 0.4\n  ch_database: x\n  ch_telemetry_database: x_telemetry\n"
        "  web_workers: 3.0\n  runtime_dir: '/run/loom '\n"
    )
    for name in [k for k in os.environ if k.startswith("LOOM_")]:
        monkeypatch.delenv(name)
    monkeypatch.setenv("LOOM_SETTINGS_FILE", str(yaml_file))
    monkeypatch.setenv("LOOM_CH_HOST", "from-env")
    monkeypatch.setenv("LOOM_CH_PORT", "9")  # the file's value, copied in as the CLI does
    monkeypatch.setenv("LOOM_LOG_FORMAT", "JSON")  # copied too; the setting reads it as json
    monkeypatch.setenv("LOOM_WEB_WORKERS", "3")  # exported by scripts/serve.sh, validated
    monkeypatch.setenv("LOOM_RUNTIME_DIR", "/run/loom")  # and stripped
    monkeypatch.setenv("LOOM_LLM_MODEL", "gpt-4o")  # the provider is inferred from it
    loaded = settings.__class__(_env_file=str(env_file))
    monkeypatch.setattr(so, "settings", loaded)
    yaml_file.write_text("not: [valid")  # edited since: the listing does not read it again
    so.register_source("dashboard", lambda: ["embedding_model"])
    by_name = {r["name"]: r for r in so.rows()}
    assert by_name["ch_host"]["source"] == "env"  # the environment wins, as at startup
    assert by_name["ch_port"]["source"] == "env_file"
    assert (by_name["log_format"]["value"], by_name["log_format"]["source"]) == ("json", "env_file")
    assert by_name["memory_ask_synth_budget_ratio"]["source"] == "env_file"
    assert by_name["ch_database"]["source"] == "settings_file"
    assert by_name["web_workers"]["source"] == "settings_file"
    assert by_name["runtime_dir"]["source"] == "settings_file"
    assert by_name["llm_model"]["source"] == "env"
    assert (by_name["llm_provider"]["value"], by_name["llm_provider"]["source"]) == (
        "openai",
        "inferred",
    )
    assert by_name["embedding_model"]["source"] == "dashboard"
    assert by_name[LIVE]["source"] == "default" and by_name[LIVE]["live"] is True
    assert by_name["ch_host"]["live"] is False
    assert by_name[LIVE]["description"].startswith("memory.ask only: re-rank")
    assert by_name[LIVE]["env"] == "LOOM_MEMORY_ASK_RECENCY_WEIGHT"


def test_a_secret_shows_only_its_length(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "jwt_secret", "s" * 40)
    row = so.row("jwt_secret")
    assert row["value"] == "<masked, 40 chars>" and "s" * 8 not in str(row)
    monkeypatch.setattr(settings, "scim_token", "")
    assert so.row("scim_token")["value"] == ""  # unset shows as unset


def test_changed_keeps_the_settings_off_their_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, LIVE, 0.6)
    names = {r["name"] for r in so.rows(prefix="memory_ask_", changed=True)}
    assert LIVE in names and "memory_ask_synth_budget_ratio" not in names


@pytest.fixture
def audits(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, dict[str, Any]]]:
    rows: list[tuple[str, dict[str, Any]]] = []

    async def emit(event: str, **kw: Any) -> str:
        rows.append((event, kw))
        return ""

    monkeypatch.setattr("server.observability.audit.emit", emit)
    return rows


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch, stored: dict, audits: list) -> TestClient:
    monkeypatch.setattr(settings, "auth_required", False)
    from server.insights.app.admin_routes import admin_router

    app = FastAPI()
    register_exception_handler(app)
    app.include_router(admin_router)
    return TestClient(app, base_url="http://localhost")


def test_the_admin_routes_set_list_and_reset(
    client: TestClient, stored: dict, audits: list
) -> None:
    r = client.post("/v1/admin/settings.set", json={"name": LIVE, "value": 0.45})
    assert r.status_code == 200, r.text
    assert r.json()["setting"]["value"] == 0.45 and r.json()["setting"]["source"] == "override"
    assert stored == {(LIVE,): 0.45}
    listed = client.post("/v1/admin/settings.list", json={"prefix": LIVE}).json()["settings"]
    assert [s["value"] for s in listed if s["name"] == LIVE] == [0.45]
    r = client.post("/v1/admin/settings.set", json={"name": LIVE, "clear": True})
    assert r.json()["setting"] == {**r.json()["setting"], "value": 0.2, "source": "default"}
    assert stored == {}
    assert [(e, kw["subject"]) for e, kw in audits] == [
        (
            "setting.changed",
            {
                "name": LIVE,
                "value": 0.45,
                "previous": 0.2,
                "previous_source": "default",
                "cleared": False,
            },
        ),
        (
            "setting.changed",
            {
                "name": LIVE,
                "value": 0.2,
                "previous": 0.45,
                "previous_source": "override",
                "cleared": True,
            },
        ),
    ]


def test_the_admin_route_refuses_what_it_cannot_store(client: TestClient, audits: list) -> None:
    r = client.post("/v1/admin/settings.set", json={"name": "ch_host", "value": "x"})
    assert r.status_code == 422 and "read once at startup" in r.text
    r = client.post("/v1/admin/settings.set", json={"name": LIVE})
    assert r.status_code == 422  # neither a value nor clear
    r = client.post("/v1/admin/settings.set", json={"name": LIVE, "clear": True})
    assert r.status_code == 422 and "no override to reset" in r.text
    assert audits == []


def test_the_cli_records_the_stored_value_before_its_change(
    monkeypatch: pytest.MonkeyPatch,
    stored: dict,
    audits: list,
    capsys: pytest.CaptureFixture[str],
) -> None:
    import server.cli._ch as cli_ch
    from server.cli import settings_cmd

    def run_connected(run: Any, **_declared: object) -> Any:
        import asyncio

        return asyncio.run(run(None))

    monkeypatch.setattr(cli_ch, "run_connected", run_connected)
    monkeypatch.setattr(settings_cmd, "run_connected", run_connected)
    stored[(LIVE,)] = 0.35  # an override this CLI process has not adopted
    args = argparse.Namespace(settings_cmd="set", name=LIVE, value="0.4", expect="0.2")
    assert settings_cmd._cmd_change(args) == 2  # the value in force is 0.35
    assert "not the expected '0.2'" in capsys.readouterr().err
    args = argparse.Namespace(settings_cmd="set", name=LIVE, value="0.4", expect=None)
    assert settings_cmd._cmd_change(args) == 0
    assert "✓ set: memory_ask_recency_weight = 0.4 (override)" in capsys.readouterr().out
    args = argparse.Namespace(settings_cmd="reset", name=LIVE, expect=None)
    assert settings_cmd._cmd_change(args) == 0
    assert [kw["subject"]["previous"] for _, kw in audits] == [0.35, 0.4]
    assert all(kw["actor"].startswith("cli:") for _, kw in audits)
    assert {(kw["org"], kw["namespace"]) for _, kw in audits} == {("-", "-")}
    assert settings_cmd._cmd_change(args) == 2  # nothing stored any more
    assert "no override to reset" in capsys.readouterr().err


async def test_expected_refuses_a_value_that_moved(stored: dict) -> None:
    stored[(LIVE,)] = 0.35  # another operator's change
    with pytest.raises(so.SettingMovedError, match="not the expected 0.2") as e:
        await so.change(LIVE, 0.4, expected=0.2)
    assert e.value.extra == {"current": 0.35} and stored == {(LIVE,): 0.35}
    _, row = await so.change(LIVE, 0.4, expected="0.35")  # written as for set
    assert row is not None and row["value"] == 0.4


def test_the_admin_route_refuses_a_change_whose_expected_value_moved(
    client: TestClient, stored: dict, audits: list
) -> None:
    stored[(LIVE,)] = 0.35
    r = client.post("/v1/admin/settings.set", json={"name": LIVE, "value": 0.4, "expected": 0.2})
    assert r.status_code == 409 and r.json()["detail"]["current"] == 0.35
    assert stored == {(LIVE,): 0.35} and audits == []


def test_the_history_route_reads_the_recorded_changes(
    monkeypatch: pytest.MonkeyPatch, client: TestClient
) -> None:
    from server.insights.store import admin as admin_repo

    seen: list[tuple[str, str, int]] = []

    async def setting_changes(event: str, name: str, limit: int, *, ch: Any = None) -> list:
        seen.append((event, name, limit))
        return _HISTORY

    monkeypatch.setattr(admin_repo, "setting_changes", setting_changes)
    r = client.post("/v1/admin/settings.history", json={"name": "", "limit": 5})
    assert r.status_code == 200, r.text
    newer, older = r.json()["changes"]
    assert (newer["actor"], newer["previous"], newer["value"]) == ("cli:ops", 0.35, 0.4)
    assert newer["previous_source"] == "env"
    assert older["previous_source"] is None  # the reset of a retired setting's override
    assert seen == [("setting.changed", "", 5)]


_HISTORY = [
    {
        "ts": "2026-01-02 03:04:05.000",
        "actor": "cli:ops",
        "subject": json.dumps(
            {
                "name": LIVE,
                "value": 0.4,
                "previous": 0.35,
                "previous_source": "env",
                "cleared": False,
            }
        ),
    },
    {
        "ts": "2026-01-01 03:04:05.000",
        "actor": "cli:ops",
        "subject": json.dumps(
            {
                "name": "retired_setting",
                "value": None,
                "previous": None,
                "previous_source": None,
                "cleared": True,
            }
        ),
    },
]


def test_the_cli_history_says_when_an_undo_is_a_reset(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import asyncio

    from server.cli import settings_cmd
    from server.insights.store import admin as admin_repo

    async def setting_changes(event: str, name: str, limit: int, *, ch: Any = None) -> list:
        return _HISTORY

    monkeypatch.setattr(admin_repo, "setting_changes", setting_changes)
    monkeypatch.setattr(
        settings_cmd, "run_connected", lambda run, **_declared: asyncio.run(run(None))
    )
    args = argparse.Namespace(name="", limit=5, json=False)
    assert settings_cmd._cmd_history(args) == 0
    newer, older = capsys.readouterr().out.splitlines()
    assert "0.35 (undo: reset) → 0.4 (set)" in newer
    assert "retired_setting: null → null (reset)" in older


def test_a_cross_site_origin_is_refused_with_auth_on(monkeypatch: pytest.MonkeyPatch) -> None:
    from fastapi import HTTPException
    from starlette.requests import Request

    from server.insights.app.admin_routes import refuse_browser_reach

    monkeypatch.setattr(type(settings), "auth_actually_required", lambda _: True)

    def request(host: str, headers: dict[str, str]) -> Request:
        raw = [(k.encode(), v.encode()) for k, v in {"host": host, **headers}.items()]
        scope = {
            "type": "http",
            "scheme": "https",
            "server": (host, 443),
            "path": "/",
            "headers": raw,
        }
        return Request(scope)

    refuse_browser_reach(request("loom.example.com", {}), "setting changes")  # a remote CLI
    refuse_browser_reach(
        request("loom.example.com", {"origin": "https://loom.example.com"}), "setting changes"
    )
    with pytest.raises(HTTPException) as e:
        refuse_browser_reach(
            request("loom.example.com", {"origin": "https://attacker.example"}), "setting changes"
        )
    assert e.value.status_code == 403


def test_a_change_a_web_page_could_send_is_refused(
    client: TestClient, stored: dict, audits: list
) -> None:
    body = {"name": LIVE, "value": 0.4}
    rebound = TestClient(client.app, base_url="http://attacker.example")  # auth off, DNS rebinding
    assert rebound.post("/v1/admin/settings.set", json=body).status_code == 403
    r = client.post(
        "/v1/admin/settings.set", json=body, headers={"origin": "http://attacker.example"}
    )
    assert r.status_code == 403
    r = client.post("/v1/admin/settings.set", json=body, headers={"sec-fetch-site": "cross-site"})
    assert r.status_code == 403
    assert stored == {} and audits == []


async def test_resetting_a_retired_setting_is_audited_with_no_value_before(
    stored: dict, audits: list
) -> None:
    from server.insights.app import settings_changes

    stored[("retired_setting",)] = 3
    changed = await settings_changes.change("retired_setting", clear=True, actor="cli:ops")
    assert changed == (None, [])
    ((event, kw),) = audits
    assert event == "setting.changed" and (kw["org"], kw["namespace"]) == ("-", "-")
    assert kw["subject"] == {
        "name": "retired_setting",
        "value": None,
        "previous": None,
        "previous_source": None,
        "cleared": True,
    }


async def test_a_native_command_chunks_as_the_http_op_does_under_an_override(
    monkeypatch: pytest.MonkeyPatch, stored: dict
) -> None:
    """`loom rechunk` and knowledge.upsert share `chunk_text`: inside a native command
    it reads the stored override, not the startup default."""
    from server.core import retirement
    from server.insights.app import provider_command as pc
    from server.knowledge.app import writes

    async def _noop(*_a: Any, **_k: Any) -> bool:
        return True

    async def _register() -> None:
        retirement.get_gate().enrolled = True

    monkeypatch.setattr(pc, "register_process", _register)
    for name in ("load_active_configuration", "_retire_until"):
        monkeypatch.setattr(pc, name, _noop)
    monkeypatch.setattr(pc, "drain_task_sets", _noop)
    monkeypatch.setattr(pc, "flush_registered_buffers", _noop)
    stored[("knowledge_window_tokens_prose",)] = 100  # stored deployment-wide
    text = "words " * 1000
    try:
        default = len(writes.chunk_text(text))  # the startup default
        async with pc.model_command():
            assert len(writes.chunk_text(text)) > default
    finally:
        so.adopt({})


async def test_a_running_command_follows_a_new_override_and_logs_a_failing_run_once(
    stored: dict, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    import asyncio
    import logging

    from server.insights.app import provider_command as pc

    ticks: asyncio.Queue[None] = asyncio.Queue()

    async def one_interval(_seconds: float) -> None:
        await ticks.get()

    async def tick() -> None:
        ticks.put_nowait(None)
        for _ in range(5):
            await asyncio.sleep(0)

    real_load = ro.load

    async def unreachable(*, ch: Any = None) -> ro.Snapshot:
        raise RuntimeError("ClickHouse client not connected")

    so.adopt({})
    keeper = asyncio.create_task(pc._keep_overrides(True, sleep=one_interval))
    try:
        stored[("knowledge_window_tokens_prose",)] = 100  # stored while the command runs
        await tick()
        assert settings.knowledge_window_tokens_prose == 100
        monkeypatch.setattr(ro, "load", unreachable)
        with caplog.at_level(logging.WARNING, logger=pc.log.name):
            for _ in range(3):
                await tick()
        assert [r.getMessage() for r in caplog.records].count(
            "live-setting overrides not adopted: ClickHouse client not connected"
        ) == 1
        assert settings.knowledge_window_tokens_prose == 100  # the values it has
        monkeypatch.setattr(ro, "load", real_load)
        stored.pop(("knowledge_window_tokens_prose",))
        await tick()
        assert settings.knowledge_window_tokens_prose != 100
    finally:
        keeper.cancel()
        so.adopt({})
