"""The speaker census: which tables a speaker erasure counts, and which step a residue
key reopens. Its counts are `speaker_saga.speaker_residue`, never a table predicate."""

from __future__ import annotations

from pathlib import Path

import pytest

from server.erasure.domain.scopes import SPEAKER_ERASURE_MIGRATION
from server.erasure.store import census

MIGRATIONS = Path(__file__).resolve().parents[2] / "schemas" / "migrations"


def test_the_speaker_erasure_gate_names_its_migration() -> None:
    [migration] = MIGRATIONS.glob("*_speaker_suppressions.sql")
    assert int(migration.name.split("_", 1)[0]) == SPEAKER_ERASURE_MIGRATION


def test_twelve_tables_belong_to_a_speaker_step() -> None:
    owned = {s.table: s.speaker_step for s in census._CENSUS if s.speaker_step}
    assert owned == {
        **dict.fromkeys(
            (
                "loom.code_gh_items",
                "loom.code_pr_decision_reads",
                "loom.code_pr_history",
                "loom.code_pr_reviews",
            ),
            "speaker.code_rows",
        ),
        "loom.memory": "speaker.decisions",
        "loom.memory_versions": "speaker.decisions",
        "loom.decision_reviews": "speaker.decisions",
        "loom.decision_sources": "speaker.decisions",
        "loom.documents": "speaker.rewrite",
        "loom.discussion_turns": "speaker.rewrite",
        "loom.read_receipts": "speaker.receipts",
        "loom.read_receipts_private": "speaker.receipts",
    }
    assert census.census_tables("speaker") == [s.table for s in census._CENSUS if s.speaker_step]


def test_the_suppressions_are_a_guard_a_speaker_census_does_not_count() -> None:
    assert "loom.speaker_suppressions" not in census.census_tables("speaker")
    assert "loom.speaker_suppressions" in census.census_tables("namespace")


@pytest.mark.parametrize(
    ("residue", "steps"),
    [
        ({"versions:loom.chunks": 2}, {"speaker.purge_versions"}),
        ({"loom.documents": 1}, {"speaker.rewrite"}),
        ({"documents": 1}, {"speaker.rewrite"}),
        ({"decisions:pg:memory_current": 1}, {"speaker.decisions"}),
        ({"notes:loom.knowledge_source_rules": 1}, {"speaker.rewrite"}),
        ({"loom.decision_sources": 3}, {"speaker.decisions"}),
        ({"loom.read_receipts_private": 1}, {"speaker.receipts"}),
        ({"events:loom.agent_events": 2}, {"speaker.receipts"}),
        ({"events:loom.agent_spend_hourly": 1}, {"speaker.receipts"}),
        ({"loom.documents": 0, "versions:loom.chunks": 0}, set()),
    ],
)
def test_a_speaker_residue_key_reopens_its_step(residue: dict[str, int], steps: set[str]) -> None:
    assert census.steps_to_reopen(residue, "speaker") == steps


async def test_a_speaker_census_is_never_a_table_count() -> None:
    with pytest.raises(TypeError):
        await census.table_residue("o", "speaker", "{}")
