"""An observe_extract pass that LOOM_LLM_PROVIDER=none reaches leaves pending
(`crystallize:ready`) the observations none kept from their extraction, as
observe.crystallize does under none: none in force when a session would be taken takes no
session, and none in force before a session's replay, or taking effect during it so that it
extracted nothing, marks none of its observations DONE. Neither is a failure or a reason to
wait, so the sessions are distilled once an LLM is in force. A replay that wrote facts before
none took effect is marked DONE, and a note none keeps from its model is a failed extra:
extracting the session again would write its facts again, worded anew."""

from __future__ import annotations

from typing import Any

import pytest

from server.llm import client as llm_client
from server.memory.domain.observation_tags import CRYSTALLIZE_DONE_TAG, CRYSTALLIZE_READY_TAG
from server.memory.store.rows import MemoryRow, identity_key
from server.memory.workers import observe_extract as ox
from server.settings import settings

_READY = ["observation", CRYSTALLIZE_READY_TAG]
_DONE = ["observation", CRYSTALLIZE_DONE_TAG]


def _session(sid: str) -> dict[str, Any]:
    return {"org": "o", "namespace": "n", "agent": "a", "user_id": "-", "session_id": sid}


def _obs(sid: str) -> Any:
    return MemoryRow.model_construct(
        **_session(sid),
        memory_key=f"obs:{sid}",
        memory_type="episodic",
        value={"narrative": "[command_run] tool=Bash\ninput: pytest -q\noutput: 1 failed"},
        content_sha256=f"sha-{sid}",
        sensitivity="",
        tags=list(_READY),
        valid_at=None,
        version=10,
        actor="",
    )


def _none_takes_effect(monkeypatch: pytest.MonkeyPatch) -> None:
    """What applying a configuration that sets none does to this process."""
    monkeypatch.setattr(settings, "llm_provider", "none")
    monkeypatch.setattr(settings, "llm_model", "")
    llm_client.reset()


def _llm_comes_into_force(monkeypatch: pytest.MonkeyPatch) -> None:
    """What applying a configuration that names an LLM does to this process."""
    monkeypatch.setattr(settings, "llm_provider", "openai")
    monkeypatch.setattr(settings, "llm_model", "gpt-6-luna")
    llm_client.reset()


class _World:
    """Two ready sessions, the heads the DONE mark reads, and the tags each head holds.
    `none_at` names the step at which none takes effect, once; `writes` is the facts a
    replay writes with an LLM in force. The extras run as written, with the real client
    factory, until they distil: the events step records the session, the notes step
    writes nothing."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, none_at: str | None, writes: int = 0):
        import server.memory.store as memory_repo
        from server.memory.app import trajectory_notes as tn

        self.monkeypatch = monkeypatch
        self.none_at = none_at
        self.heads = {identity_key(vars(o)): o for o in (_obs("a"), _obs("b"))}
        self.loaded: list[str] = []
        self.replayed: list[str] = []
        self.noted: list[str] = []

        async def sessions(cfg: Any, ch: Any, **_: Any) -> list[dict[str, Any]]:
            # As the listing reads them: the sessions with an observation not marked DONE.
            return [
                _session(s) for s, tags in self.tags().items() if CRYSTALLIZE_DONE_TAG not in tags
            ]

        async def observations(session: Any, cfg: Any, ch: Any) -> list[Any]:
            self.loaded.append(session["session_id"])
            self._at("load")  # the session is taken, its replay not yet run
            return [self.heads[identity_key(vars(_obs(session["session_id"])))]]

        async def replay(session: Any, msgs: Any, observation_date: str) -> int:
            self.replayed.append(session["session_id"])
            self._at("replay")  # before the extract step asks the model
            # Under none the extract step asks no model and extracts nothing.
            return 0 if settings.llm_disabled() else writes

        async def context(*_a: Any, **_k: Any) -> list[Any]:
            self._at("extras")  # after the replay, before the extras ask for their model
            return []

        async def events(session: Any, obs: Any, *, llm: Any, res: Any, **_: Any) -> Any:
            self.noted.append(session["session_id"])
            return res

        async def notes(session: Any, obs: Any, *, llm: Any, res: Any, **_: Any) -> Any:
            return res

        async def read(keys: list[Any], **_: Any) -> dict[Any, Any]:
            return {k: self.heads[k] for k in keys if k in self.heads}

        def build(head: Any, *, version: int, tags: list[str]) -> Any:
            return head.model_copy(update={"tags": tags, "version": version})

        async def insert(rows: list[Any], read: list[Any], **_: Any) -> None:
            for row in rows:
                self.heads[identity_key(vars(row))] = row

        _llm_comes_into_force(monkeypatch)
        self._at("start")
        monkeypatch.setattr(ox, "_backoff", {})
        monkeypatch.setattr("server.core.ch.get_client", lambda: None)
        monkeypatch.setattr(ox, "find_ready_sessions", sessions)
        monkeypatch.setattr(ox, "_load_session_observations", observations)
        monkeypatch.setattr(ox, "_extract_replay", replay)
        monkeypatch.setattr(ox, "_load_session_context", context)
        monkeypatch.setattr(ox, "get_client_for_context", lambda: None)
        monkeypatch.setattr(tn, "distill_events", events)
        monkeypatch.setattr(tn, "distill_notes", notes)
        monkeypatch.setattr(memory_repo, "memory_rows_by_identity_keys", read)
        monkeypatch.setattr(memory_repo, "build_memory_version_row", build)
        monkeypatch.setattr(memory_repo, "insert_versions_over_heads", insert)

    def _at(self, step: str) -> None:
        if self.none_at == step:
            self.none_at = None  # once: a later pass runs under what is then in force
            _none_takes_effect(self.monkeypatch)

    def tags(self) -> dict[str, list[str]]:
        return {str(h.session_id): list(h.tags) for h in self.heads.values()}


@pytest.mark.parametrize(
    ("none_at", "loaded", "tags"),
    [
        # With an LLM throughout, both sessions are distilled and marked DONE, a replay
        # that extracted nothing included.
        (None, ["a", "b"], {"a": _DONE, "b": _DONE}),
        # None in force when the pass would take its first session: it takes none.
        ("start", [], {"a": _READY, "b": _READY}),
        # None taking effect during the first session's replay, which then extracted
        # nothing: that session stays ready, and the next is not taken.
        ("replay", ["a"], {"a": _READY, "b": _READY}),
    ],
)
async def test_a_pass_none_reaches_leaves_the_observations_ready(
    monkeypatch: pytest.MonkeyPatch,
    none_at: str | None,
    loaded: list[str],
    tags: dict[str, list[str]],
) -> None:
    world = _World(monkeypatch, none_at)
    result = await ox.run_pass()
    assert world.loaded == loaded and world.replayed == loaded
    assert world.tags() == tags
    assert result.failures == [] and ox._backoff == {}
    assert result.distilled_count == (2 if none_at is None else 0)


async def test_none_before_the_replay_leaves_the_session_for_an_llm(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """None taking effect once the pass took a session, before its replay: no replay
    runs, nothing is marked DONE or counted as a failure, and the session is distilled
    once an LLM is in force."""
    world = _World(monkeypatch, "load", writes=2)
    first = await ox.run_pass()
    assert world.loaded == ["a"] and world.replayed == [] and world.noted == []
    assert world.tags() == {"a": _READY, "b": _READY}
    assert first.failures == [] and first.distilled_count == 0 and ox._backoff == {}

    _llm_comes_into_force(monkeypatch)
    second = await ox.run_pass()
    assert world.replayed == ["a", "b"] and world.noted == ["a", "b"]
    assert world.tags() == {"a": _DONE, "b": _DONE}
    assert second.failures == [] and second.written_memories == 4


async def test_a_replay_that_wrote_facts_is_done_when_none_stops_its_notes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """None taking effect after a session's replay wrote facts, before its extras ask for
    their model: its observations are marked DONE and the notes count as a failed extra,
    so a later pass with an LLM does not extract the session again."""
    world = _World(monkeypatch, "extras", writes=2)
    first = await ox.run_pass()
    assert world.replayed == ["a"] and world.noted == []
    assert world.tags() == {"a": _DONE, "b": _READY}
    assert first.distilled_count == 1 and first.written_memories == 2
    assert len(first.failures) == 1 and first.failures[0].startswith("llm: LLMDisabledError")
    assert ox._backoff == {}

    _llm_comes_into_force(monkeypatch)
    second = await ox.run_pass()
    assert world.replayed == ["a", "b"] and world.noted == ["b"]
    assert world.tags() == {"a": _DONE, "b": _DONE}
    assert second.failures == [] and second.written_memories == 2
