"""conversation.get {ref}: the turns around a search hit's turn, read in the first namespace
of the caller's fan-out that holds the session, under that namespace's reach."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.auth.fanout import Split
from server.core.ch import sequential_reads_active
from server.knowledge.api.models_conversations import ConversationGetInput
from server.knowledge.app import conversations as app
from server.knowledge.domain.session_reach import NamespaceReach, Reach
from server.knowledge.store import conversations as conversation_repo
from server.knowledge.store import session_lexical as S
from tests.unit._fake_credentials import OPENAI_KEY

T0 = datetime(2026, 11, 2, 10, 0, tzinfo=UTC)
ME = "human:ana@example.com"


def _reach(namespace: str, *, everyone: bool, own: bool = False) -> Reach:
    return Reach(
        me=ME,
        mine=(ME,),
        by_ns={
            namespace: NamespaceReach(
                namespace,
                everyone=everyone,
                own=own,
                recording=everyone and not own,
                not_before_s=0,
                owner_email="",
            )
        },
    )


@dataclass
class World:
    """The reads a ref read makes: the namespaces it may look in, which of them hold the
    session (namespace, source), the session's numbered turns (n -> (text, writer)), and
    the reach of the namespace it reads."""

    fanout: list[str] = field(default_factory=lambda: ["home"])
    holders: set[tuple[str, str]] = field(default_factory=lambda: {("home", "conversation")})
    turns: dict[int, tuple[str, str]] = field(default_factory=dict)
    everyone: bool = True
    own: bool = True
    creators: dict[str, str] = field(default_factory=dict)
    thread: dict[str, Any] | None = None
    # The sessions the caller may delete (`deletable_sessions`).
    deletable: set[tuple[str, str]] = field(default_factory=set)
    # What the reads were asked.
    asked_sources: list[list[str]] = field(default_factory=list)
    reach_asked: list[list[str]] = field(default_factory=list)
    windows: list[tuple[str, str, str, tuple[int, ...], Any]] = field(default_factory=list)
    deletable_asked: list[tuple[set[tuple[str, str]], tuple[str, ...]]] = field(
        default_factory=list
    )
    sequential: list[bool] = field(default_factory=list)
    threads_read: int = 0


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> World:
    w = World()

    async def fanout(_org: str, namespace: str, scope: str | None, **_kw: Any) -> Split:
        assert scope == "all_mine"
        return Split([namespace, *[n for n in w.fanout if n != namespace]], [])

    async def session_source(_org: str, namespaces: list[str], _sid: str) -> set[tuple[str, str]]:
        w.asked_sources.append(list(namespaces))
        w.sequential.append(sequential_reads_active())
        return {h for h in w.holders if h[0] in namespaces}

    async def reach(_org: str, namespaces: list[str]) -> Reach:
        w.reach_asked.append(list(namespaces))
        return _reach(namespaces[0], everyone=w.everyone, own=w.own)

    def window(source: str):
        async def read(
            _org: str, ns: str, sid: str, numbers: Any, *, writers: Any = None
        ) -> list[dict[str, Any]]:
            w.windows.append((source, ns, sid, tuple(sorted(numbers)), writers))
            w.sequential.append(sequential_reads_active())
            total = max(w.turns, default=0)
            return [
                {
                    "n": n,
                    "said": "user" if n % 2 else "assistant",
                    "ts": T0 + timedelta(minutes=n),
                    "writers": [writer],
                    "turn_text": text,
                    "total": total,
                }
                for n, (text, writer) in sorted(w.turns.items())
                if n in numbers and (writers is None or writer in writers)
            ]

        return read

    async def fetch_thread(*_a: Any, **_kw: Any) -> dict[str, Any] | None:
        w.threads_read += 1
        return w.thread

    async def creators(_org: str, writers: Any) -> dict[str, str]:
        return {k: v for k, v in w.creators.items() if k in set(writers)}

    async def deletable(
        _org: str, sessions: set[tuple[str, str]], mine: tuple[str, ...]
    ) -> set[tuple[str, str]]:
        w.deletable_asked.append((sessions, mine))
        return sessions & w.deletable

    monkeypatch.setattr(app, "deletable_sessions", deletable)
    monkeypatch.setattr(app, "namespaces_to_search", fanout)
    monkeypatch.setattr(app, "session_reach", reach)
    monkeypatch.setattr(app, "token_creators", creators)
    monkeypatch.setattr(S, "session_source", session_source)
    monkeypatch.setattr(S, "conversation_window", window("conversation"))
    monkeypatch.setattr(S, "evidence_window", window("evidence"))
    monkeypatch.setattr(conversation_repo, "fetch_thread", fetch_thread)
    return w


def _turns(count: int, writer: str = ME) -> dict[int, tuple[str, str]]:
    return {n: (f"turn {n}", writer) for n in range(1, count + 1)}


async def _get(ref: str, *, namespace: str = "home", **kw: Any):
    return await app.handle_conversation_get(
        ConversationGetInput(org="o", namespace=namespace, agent="*", ref=ref, **kw)
    )


@pytest.mark.parametrize("source", ["conversation", "evidence"])
async def test_the_window_holds_three_turns_each_side_of_the_ref(world: World, source: str) -> None:
    world.holders = {("home", source)}
    world.turns = _turns(50)
    world.thread = {"title": "cache layer redesign", "created_at": T0, "updated_at": T0}
    out = await _get("session:9f3c#41", window=3)
    assert out.found and out.thread_id == "9f3c" and out.namespace == "home"
    assert out.source == source and out.msg_count == 50
    assert [t.ref for t in out.turns] == [f"session:9f3c#{n}" for n in range(38, 45)]
    assert [t.content for t in out.turns] == [f"turn {n}" for n in range(38, 45)]
    assert out.turns[0].said == "assistant" and out.turns[0].ts == T0 + timedelta(minutes=38)
    assert world.windows == [(source, "home", "9f3c", tuple(range(38, 45)), None)]
    # only a recorded session has a thread row, and so a title
    assert out.title == ("cache layer redesign" if source == "conversation" else "")
    assert world.threads_read == (1 if source == "conversation" else 0)
    assert out.messages == []


async def test_the_window_starts_at_the_first_turn(world: World) -> None:
    world.turns = _turns(4)
    out = await _get("session:s#2", window=3)
    assert world.windows[0][3] == (1, 2, 3, 4, 5)
    assert [t.ref for t in out.turns] == [f"session:s#{n}" for n in range(1, 5)]


async def test_a_session_id_with_label_characters_round_trips(world: World) -> None:
    world.turns = _turns(1)
    # the id is label-escaped and may hold a '#': the turn number follows the last one
    out = await _get("session:a%20b#c#1", window=0)
    assert world.windows[0][2] == "a b#c" and out.thread_id == "a b#c"
    assert [t.ref for t in out.turns] == ["session:a%20b#c#1"]


async def test_the_session_is_read_in_the_first_namespace_of_the_fanout_that_holds_it(
    world: World,
) -> None:
    world.fanout = ["home", "team", "other"]
    world.holders = {("team", "evidence"), ("other", "conversation")}
    world.turns = _turns(3)
    out = await _get("session:s#2")
    assert world.asked_sources == [["home", "team", "other"]]
    # that namespace's reach, and the answer names it
    assert world.reach_asked == [["team"]]
    assert (out.namespace, out.source) == ("team", "evidence")


async def test_a_recorded_session_is_read_from_its_recording(world: World) -> None:
    world.holders = {("home", "evidence"), ("home", "conversation")}
    world.turns = _turns(2)
    out = await _get("session:s#1")
    assert out.source == "conversation" and world.windows[0][0] == "conversation"


async def test_a_session_no_readable_namespace_holds_is_missing(world: World) -> None:
    world.holders = {("elsewhere", "conversation")}
    out = await _get("session:s#1")
    assert not out.found and out.thread_id == "s" and out.turns == []
    assert world.windows == [] and world.reach_asked == []


async def test_where_only_the_callers_sessions_are_read_the_window_keeps_their_turns(
    world: World,
) -> None:
    world.everyone, world.own = False, False
    world.turns = {1: ("mine", ME), 2: ("theirs", "human:ben@example.com"), 3: ("mine too", ME)}
    out = await _get("session:s#1", window=2)
    assert world.windows[0][4] == (ME,)
    assert [(t.ref, t.content) for t in out.turns] == [
        ("session:s#1", "mine"),
        ("session:s#3", "mine too"),
    ]
    # another writer's turn answers as a missing one
    assert not (await _get("session:s#2")).found


async def test_where_every_session_is_read_each_turn_names_its_writer(world: World) -> None:
    world.own = False
    token = "process:sa:ben-bot"
    world.turns = {1: ("mine", ME), 2: ("ben's", "human:ben@example.com"), 3: ("bot", token)}
    world.creators = {token: "ben@example.com"}
    out = await _get("session:s#2", window=1)
    assert world.windows[0][4] is None
    assert [t.by for t in out.turns] == ["", "ben@example.com", "ben@example.com(token)"]


async def test_a_turn_that_reads_as_high_is_left_out_and_never_served(world: World) -> None:
    world.turns = {1: ("before", ME), 2: ("deploy with " + OPENAI_KEY, ME), 3: ("after", ME)}
    out = await _get("session:s#1", window=2)
    # the others keep their numbers
    assert [t.ref for t in out.turns] == ["session:s#1", "session:s#3"]
    held = await _get("session:s#2")
    assert not held.found and held.turns == []


async def test_the_window_says_whether_the_caller_may_delete_the_session(world: World) -> None:
    world.fanout = ["home", "team"]
    world.holders = {("team", "conversation")}
    world.turns = _turns(2)
    assert (await _get("session:s#1")).deletable is False
    world.deletable = {("team", "s")}
    assert (await _get("session:s#1")).deletable is True
    # asked for the session in the namespace it was read in, with the caller's writer list
    assert world.deletable_asked[-1] == ({("team", "s")}, (ME,))


async def test_a_removed_turn_answers_as_a_missing_one(world: World) -> None:
    world.turns = {1: ("first", ME), 3: ("third", ME)}
    out = await _get("session:s#2", window=1)
    assert not out.found and out.turns == []


async def test_a_long_turn_is_cut_and_marked(world: World) -> None:
    world.turns = {1: ("x" * 50, ME), 2: ("y" * 40, ME)}
    out = await _get("session:s#1", window=1, max_chars=40)
    assert [(len(t.content), t.truncated) for t in out.turns] == [(40, True), (40, False)]


async def test_the_reads_run_with_sequential_consistency(world: World) -> None:
    world.turns = _turns(1)
    await _get("session:s#1")
    assert world.sequential == [True, True]


async def test_refs_read_together_read_the_fanout_reach_labels_and_deletes_once(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Several refs read at once, as a parked page reads its turns: the fan-out, the
    reach, the labels and who may delete are read once, each session's holder, thread and
    turns once (the turns its refs' windows hold, none between them), and each ref gets
    its own answer in order; a turn its window does not hold answers as missing."""
    from server.knowledge.domain.session_refs import parse_ref

    world.turns = _turns(5)
    world.thread = {"title": "cache layer redesign", "created_at": T0, "updated_at": T0}
    fanouts: list[str] = []
    labelled: list[set[str]] = []
    fanout, creators = app.namespaces_to_search, app.token_creators

    async def counted_fanout(org: str, namespace: str, scope: str | None, **kw: Any) -> Split:
        fanouts.append(namespace)
        return await fanout(org, namespace, scope, **kw)

    async def counted_creators(org: str, writers: Any) -> dict[str, str]:
        labelled.append(set(writers))
        return await creators(org, writers)

    monkeypatch.setattr(app, "namespaces_to_search", counted_fanout)
    monkeypatch.setattr(app, "token_creators", counted_creators)
    refs = [parse_ref(r) for r in ("session:s#2", "session:s#4", "session:t#9", "session:s#40")]
    out = await app.read_turns_around("o", "home", refs, window=0, max_chars=2000)
    assert [(o.found, o.thread_id) for o in out] == [
        (True, "s"),
        (True, "s"),
        (False, "t"),
        (False, "s"),
    ]
    assert [[t.content for t in o.turns] for o in out[:2]] == [["turn 2"], ["turn 4"]]
    assert out[0].title == "cache layer redesign" and out[0].msg_count == 5
    assert fanouts == ["home"] and len(labelled) == 1
    assert world.asked_sources == [["home"], ["home"]] and world.reach_asked == [["home"]]
    assert [w[2:4] for w in world.windows] == [("s", (2, 4, 40)), ("t", (9,))]
    assert world.threads_read == 2
    assert world.deletable_asked == [({("home", "s")}, (ME,))]


async def test_refs_of_many_sessions_read_a_few_sessions_at_a_time(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The refs of many sessions, as a page of a wide search parks them, read
    `_SESSION_READS_AT_ONCE` sessions' turns at a time, one read a session."""
    from server.knowledge.domain.session_refs import parse_ref

    world.turns = _turns(3)
    window = S.conversation_window
    in_flight, peak = 0, 0

    async def counted(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        nonlocal in_flight, peak
        in_flight += 1
        peak = max(peak, in_flight)
        await asyncio.sleep(0)
        in_flight -= 1
        return await window(*args, **kwargs)

    monkeypatch.setattr(S, "conversation_window", counted)
    refs = [parse_ref(f"session:s{n}#{turn}") for n in range(12) for turn in (1, 3)]
    out = await app.read_turns_around("o", "home", refs, window=0, max_chars=2000)
    assert all(o.found for o in out) and len(world.windows) == 12
    assert peak == app._SESSION_READS_AT_ONCE
