"""The live bounds agree: a wire field's bound is its setting's, a default never exceeds
its ceiling, and a pair that breaks that is refused at startup and at a live change."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from server.core import settings_overrides
from server.core.errors import ValidationError as LoomValidationError
from server.memory.api.models_loom_search import SearchInput
from server.settings import Settings, settings


def _le(fields: dict[str, Any], name: str) -> float:
    return next(m.le for m in fields[name].metadata if hasattr(m, "le"))


def test_the_live_deadline_wire_bound_is_its_ceiling_setting_bound() -> None:
    wire = _le(SearchInput.model_fields, "live_deadline_ms")
    assert wire == _le(Settings.model_fields, "knowledge_live_search_timeout_max_s") * 1000


@pytest.mark.parametrize(
    "name", ["knowledge_live_search_timeout_s", "knowledge_live_search_timeout_max_s"]
)
def test_the_live_search_deadline_is_bounded_by_the_proxy_read_timeout(name: str) -> None:
    assert _le(Settings.model_fields, name) == 600
    with pytest.raises(ValidationError):
        Settings(_env_file=None, **{name: 601})  # type: ignore[call-arg]


def test_a_default_deadline_past_its_ceiling_is_refused_naming_both() -> None:
    with pytest.raises(ValidationError) as caught:
        Settings(  # type: ignore[call-arg]
            _env_file=None,
            knowledge_live_search_timeout_s=40,
            knowledge_live_search_timeout_max_s=30,
        )
    text = str(caught.value)
    assert "LOOM_KNOWLEDGE_LIVE_SEARCH_TIMEOUT_S" in text
    assert "LOOM_KNOWLEDGE_LIVE_SEARCH_TIMEOUT_MAX_S" in text
    # A live change that would break the pair is refused, judged with the settings in force.
    with pytest.raises(LoomValidationError):
        settings_overrides.check(
            "knowledge_live_search_timeout_s", settings.knowledge_live_search_timeout_max_s + 1
        )


def test_the_shipped_defaults_are_within_their_maxima() -> None:
    defaults = Settings(_env_file=None)  # type: ignore[call-arg]
    assert defaults.knowledge_live_search_timeout_s <= defaults.knowledge_live_search_timeout_max_s
    for name in ("knowledge_live_search_timeout_s", "knowledge_live_search_timeout_max_s"):
        assert getattr(defaults, name) <= _le(Settings.model_fields, name)


def test_the_live_query_wire_bounds_are_their_settings_bounds() -> None:
    from server.live.api.models import LiveQueryInput

    wire = LiveQueryInput.model_fields
    assert (
        _le(wire, "deadline_ms") == _le(Settings.model_fields, "live_query_deadline_max_s") * 1000
    )
    calls = next(m.max_length for m in wire["calls"].metadata if hasattr(m, "max_length"))
    assert calls == _le(Settings.model_fields, "live_query_max_calls")
    assert _le(wire, "handle_ttl_s") == _le(Settings.model_fields, "live_handle_ttl_s")
    ge = next(m.ge for m in wire["handle_ttl_s"].metadata if hasattr(m, "ge"))
    assert ge == next(
        m.ge for m in Settings.model_fields["live_handle_ttl_s"].metadata if hasattr(m, "ge")
    )


def test_a_live_query_default_past_its_ceiling_is_refused_naming_both() -> None:
    with pytest.raises(ValidationError) as caught:
        Settings(  # type: ignore[call-arg]
            _env_file=None, live_query_deadline_s=200, live_query_deadline_max_s=120
        )
    text = str(caught.value)
    assert "LOOM_LIVE_QUERY_DEADLINE_S" in text
    assert "LOOM_LIVE_QUERY_DEADLINE_MAX_S" in text
    with pytest.raises(LoomValidationError):
        settings_overrides.check("live_query_deadline_s", settings.live_query_deadline_max_s + 1)
    defaults = Settings(_env_file=None)  # type: ignore[call-arg]
    assert defaults.live_query_deadline_s <= defaults.live_query_deadline_max_s
