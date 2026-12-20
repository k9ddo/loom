"""The mirror divergence heal runs on its own clock: once per
LOOM_ENTITY_HEAL_INTERVAL_SECONDS, the first pass after boot always due, and under
LOOM_LLM_PROVIDER=none too."""

from __future__ import annotations

from server.memory.workers import entity_extractor as ee
from server.settings import settings


def test_heal_is_due_once_per_interval(monkeypatch) -> None:
    monkeypatch.setattr(settings, "entity_heal_interval_seconds", 900)
    ee._HEAL_LAST_RUN["at"] = 0.0
    assert ee._heal_due(now=1000.0) is True  # first pass after boot
    assert ee._heal_due(now=1500.0) is False  # 500 s later: not yet
    assert ee._heal_due(now=1900.0) is True  # 900 s later: due again
    assert ee._heal_due(now=1901.0) is False


def test_zero_interval_means_every_pass(monkeypatch) -> None:
    monkeypatch.setattr(settings, "entity_heal_interval_seconds", 0)
    ee._HEAL_LAST_RUN["at"] = 0.0
    assert ee._heal_due(now=10.0) and ee._heal_due(now=11.0)


async def test_under_none_a_pass_heals_the_mirror_and_reads_no_candidate(monkeypatch) -> None:
    # The heal calls no model, so LOOM_LLM_PROVIDER=none does not hold the worker: the
    # pass reads no candidate, calls no model and heals on its own clock.
    import server.memory.store as memory_repo

    monkeypatch.setattr(settings, "llm_provider", "none")
    monkeypatch.setattr(settings, "llm_model", "")
    monkeypatch.setattr(settings, "entity_heal_interval_seconds", 900)
    monkeypatch.setitem(ee._HEAL_LAST_RUN, "at", 0.0)

    async def read(*args: object, **kwargs: object) -> list[dict[str, object]]:
        raise AssertionError("a candidate was read under none")

    def model() -> object:
        raise AssertionError("a model client was asked for under none")

    healed: list[int] = []

    async def heal(*, limit: int) -> int:
        healed.append(limit)
        return 3

    monkeypatch.setattr(ee, "_next_candidates", read)
    monkeypatch.setattr("server.llm.client.get_llm_client", model)
    monkeypatch.setattr(memory_repo, "heal_divergent_entities", heal)
    result = await ee.run_pass()
    assert (healed, result.healed_divergent) == ([200], 3)
    assert not result.extracted and not result.failures
