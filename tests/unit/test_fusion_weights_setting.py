"""`search_fusion_weights`: a JSON object of fusion legs and weights from 0 to 4, refused
at startup and on a runtime override alike when it names another leg or another
weight, and read as every leg's weight, 1 where it names none."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from server.knowledge.app import search_legs
from server.settings import Settings, settings
from server.settings._live import coerce
from server.settings.catalog import FUSION_LEGS, MemorySearchSettings, parse_fusion_weights


@pytest.mark.parametrize(
    ("raw", "says"),
    [
        ('{"vibes": 1}', "'vibes' is no fusion leg"),
        ('{"lexical": 4.1}', "the weight of lexical is a number from 0 to 4"),
        ('{"lexical": -0.5}', "the weight of lexical is a number from 0 to 4"),
        ('{"keys": true}', "the weight of keys is a number from 0 to 4"),
        ('{"keys": "2"}', "the weight of keys is a number from 0 to 4"),
        ("[1, 2]", "JSON object"),
    ],
)
def test_a_weight_out_of_shape_is_refused_by_startup_and_by_an_override(
    raw: str, says: str
) -> None:
    """Fails when a value the fusion cannot use loads at startup, or a runtime override
    (validated by the field's annotations alone) takes it."""
    with pytest.raises(ValidationError, match=says):
        MemorySearchSettings(search_fusion_weights=raw)
    with pytest.raises(ValidationError, match=says):
        coerce(Settings, "search_fusion_weights", raw)


def test_every_leg_weighs_one_unless_named(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the empty default or a partial object leaves a leg without its
    weight, or a named weight is not the one served."""
    assert MemorySearchSettings().search_fusion_weights == ""
    assert search_legs.fusion_weights(1.0) == (dict.fromkeys(FUSION_LEGS, 1.0), 60.0)
    monkeypatch.setattr(settings, "search_fusion_weights", '{"lexical": 0, "rewrite": 2.5}')
    weights, _ = search_legs.fusion_weights(1.0)
    assert weights == {**dict.fromkeys(FUSION_LEGS, 1.0), "lexical": 0.0, "rewrite": 2.5}
    assert coerce(Settings, "search_fusion_weights", '{"keys": 4}') == '{"keys": 4}'
    assert parse_fusion_weights("  ") == {}
