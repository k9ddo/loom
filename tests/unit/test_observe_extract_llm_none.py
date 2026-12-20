"""An observe_extract pass that LOOM_LLM_PROVIDER=none reaches leaves the observations
pending (`crystallize:ready`), as observe.crystallize does under none: none in force when
a session would be taken takes no session, and none that takes effect during a session's
replay marks none of its observations DONE. Neither is a failure or a reason to wait, so
the sessions are distilled once an LLM is in force."""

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


class _World:
    """Two ready sessions, the heads the DONE mark reads, and the tags each head holds."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, none_at: str | None) -> None:
        import server.memory.store as memory_repo

        self.heads = {identity_key(vars(o)): o for o in (_obs("a"), _obs("b"))}
        self.loaded: list[str] = []
        self.replayed: list[str] = []

        async def sessions(cfg: Any, ch: Any, **_: Any) -> list[dict[str, Any]]:
            return [_session("a"), _session("b")]

        async def observations(session: Any, cfg: Any, ch: Any) -> list[Any]:
            self.loaded.append(session["session_id"])
            return [self.heads[identity_key(vars(_obs(session["session_id"])))]]

        async def replay(session: Any, msgs: Any, observation_date: str) -> int:
            self.replayed.append(session["session_id"])
            if none_at == "replay":
                _none_takes_effect(monkeypatch)  # a reset applied straight from a request
            return 0

        async def extras(*_a: Any, **_k: Any) -> Any:
            return _NoExtras()

        async def context(*_a: Any, **_k: Any) -> list[Any]:
            return []

        async def read(keys: list[Any], **_: Any) -> dict[Any, Any]:
            return {k: self.heads[k] for k in keys if k in self.heads}

        def build(head: Any, *, version: int, tags: list[str]) -> Any:
            return head.model_copy(update={"tags": tags, "version": version})

        async def insert(rows: list[Any], read: list[Any], **_: Any) -> None:
            for row in rows:
                self.heads[identity_key(vars(row))] = row

        monkeypatch.setattr(settings, "llm_provider", "openai")
        monkeypatch.setattr(settings, "llm_model", "gpt-6-luna")
        if none_at == "start":
            _none_takes_effect(monkeypatch)
        monkeypatch.setattr(ox, "_backoff", {})
        monkeypatch.setattr("server.core.ch.get_client", lambda: None)
        monkeypatch.setattr(ox, "find_ready_sessions", sessions)
        monkeypatch.setattr(ox, "_load_session_observations", observations)
        monkeypatch.setattr(ox, "_extract_replay", replay)
        monkeypatch.setattr(ox, "_distill_extras", extras)
        monkeypatch.setattr(ox, "_load_session_context", context)
        monkeypatch.setattr(ox, "get_client_for_context", lambda: None)
        monkeypatch.setattr(memory_repo, "memory_rows_by_identity_keys", read)
        monkeypatch.setattr(memory_repo, "build_memory_version_row", build)
        monkeypatch.setattr(memory_repo, "insert_versions_over_heads", insert)

    def tags(self) -> dict[str, list[str]]:
        return {str(h.session_id): list(h.tags) for h in self.heads.values()}


class _NoExtras:
    events_written = procedure_written = hint_written = 0
    failures: list[str] = []


@pytest.mark.parametrize(
    ("none_at", "loaded", "tags"),
    [
        # With an LLM throughout, both sessions are distilled and marked DONE.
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
