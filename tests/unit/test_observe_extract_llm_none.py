"""An observe_extract pass that LOOM_LLM_PROVIDER=none reaches leaves pending
(`crystallize:ready`) the observations none kept from their extraction, as
observe.crystallize does under none: none in force when a session would be taken takes no
session, and none in force before a session's replay, or taking effect before its extract step
asks the model, marks none of its observations DONE. Neither is a failure or a reason to wait,
so the sessions are distilled once an LLM is in force. A replay whose extract step asked the
model, that the defer list queued or that had no turns to send is marked DONE whatever is in
force when it returns, and a note none keeps from its model is a failed extra: extracting the
session again would write its facts again, worded anew."""

from __future__ import annotations

from typing import Any

import pytest

from server.llm import client as llm_client
from server.memory.api.models_bulk import MemorySetFromMessagesOutput, _BulkSetResult
from server.memory.domain.observation_tags import CRYSTALLIZE_DONE_TAG, CRYSTALLIZE_READY_TAG
from server.memory.store.rows import MemoryRow, identity_key
from server.memory.workers import observe_extract as ox
from server.observability import degradations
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
    `none_at` names the step at which none takes effect, once, and `llm_at` the step at
    which an LLM comes back; `writes` is the facts a replay writes with an LLM in force, and
    `defer` has the defer list queue each replay. The replay runs as written up to the
    extract handler, and the extras with the real client factory until they distil: the
    events step records the session, the notes step writes nothing."""

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        none_at: str | None,
        writes: int = 0,
        *,
        llm_at: str | None = None,
        defer: bool = False,
    ):
        import server.memory.app.extract.handler as mx
        import server.memory.store as memory_repo
        from server.memory.app import trajectory_notes as tn

        self.monkeypatch = monkeypatch
        self.none_at = none_at
        self.llm_at = llm_at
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

        async def extract(inp: Any) -> MemorySetFromMessagesOutput:
            self.replayed.append(inp.session_id)
            out = MemorySetFromMessagesOutput(deferred=defer)  # queued before any step runs
            if not defer:
                self._at("replay")  # before the extract step asks the model
                # Under none the extract step asks no model: it extracts nothing and leaves
                # the note the replay reads.
                if settings.llm_disabled():
                    degradations.partial("llm", "extraction_skipped", "LOOM_LLM_PROVIDER=none")
                else:
                    out.llm_provider = "openai"
                    out.written = [
                        _BulkSetResult(memory_key=f"f{i}", version=1) for i in range(writes)
                    ]
            self._at("wrote")  # the replay's work done, before it returns
            return out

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
        monkeypatch.setattr(mx, "handle_memory_set_from_messages", extract)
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
        if self.llm_at == step:
            self.llm_at = None
            _llm_comes_into_force(self.monkeypatch)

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
        # None taking effect during the first session's replay, before its extract step
        # asks the model: that session stays ready, and the next is not taken.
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


@pytest.mark.parametrize(
    "none_at",
    [
        # Once the replay wrote its facts, before it returns.
        "wrote",
        # Once the replay returned, before the extras ask for their model.
        "extras",
    ],
)
async def test_a_replay_that_wrote_facts_is_done_when_none_stops_its_notes(
    monkeypatch: pytest.MonkeyPatch, none_at: str
) -> None:
    """None taking effect after a session's replay wrote facts: its observations are
    marked DONE and the notes count as a failed extra, so a later pass with an LLM does not
    extract the session again."""
    world = _World(monkeypatch, none_at, writes=2)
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


async def test_a_session_with_no_turns_to_replay_is_done_when_none_stops_its_notes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A session whose observations carry no result has no turns to replay, so its replay
    asks no model: none taking effect before its notes ask for theirs marks it DONE, with
    the notes as a failed extra, as for a replay that wrote facts."""
    world = _World(monkeypatch, "extras")
    for key, head in list(world.heads.items()):
        world.heads[key] = head.model_copy(
            update={"value": {"narrative": "[command_run] tool=Bash\ninput: pytest -q"}}
        )
    first = await ox.run_pass()
    assert world.loaded == ["a"] and world.replayed == [] and world.noted == []
    assert world.tags() == {"a": _DONE, "b": _READY}
    assert first.distilled_count == 1 and first.written_memories == 0
    assert len(first.failures) == 1 and first.failures[0].startswith("llm: LLMDisabledError")
    assert ox._backoff == {}

    _llm_comes_into_force(monkeypatch)
    await ox.run_pass()
    assert world.replayed == [] and world.noted == ["b"]
    assert world.tags() == {"a": _DONE, "b": _DONE}


@pytest.mark.parametrize(
    ("none_at", "llm_at", "defer", "tags", "failures"),
    [
        # None in force when the extract step ran, an LLM back before the replay returns:
        # the turns were not extracted, so the session stays ready.
        ("replay", "wrote", False, {"a": _READY, "b": _READY}, 0),
        # The defer list queued the replay and none took effect before it returned: the
        # queued window is the extraction queue's (extracted if an LLM is in force when
        # the queue replays it), so the session is done and its notes fail.
        ("wrote", None, True, {"a": _DONE, "b": _READY}, 1),
    ],
)
async def test_what_the_extract_step_did_decides_whether_the_session_is_done(
    monkeypatch: pytest.MonkeyPatch,
    none_at: str,
    llm_at: str | None,
    defer: bool,
    tags: dict[str, list[str]],
    failures: int,
) -> None:
    """Whether the session is marked DONE follows what its replay's extract step did,
    not what is in force when the replay returns."""
    world = _World(monkeypatch, none_at, writes=2, llm_at=llm_at, defer=defer)
    first = await ox.run_pass()
    assert world.replayed == ["a"] and world.tags() == tags
    assert first.written_memories == 0 and len(first.failures) == failures
    assert all(f.startswith("llm: LLMDisabledError") for f in first.failures)
    assert ox._backoff == {}

    _llm_comes_into_force(monkeypatch)
    await ox.run_pass()
    assert world.replayed == ["a", *(t for t, v in tags.items() if v == _READY)]
    assert world.tags() == {"a": _DONE, "b": _DONE}
