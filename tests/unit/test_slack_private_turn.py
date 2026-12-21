"""The sync turn of a `slack` source of private channels: nothing read of a channel
before its notice is confirmed, each channel's access list from its human members'
confirmed emails, an unread or oversized member list that admits nobody and writes no
listing row, the lists rewritten when a member leaves, a channel that turns public or
shared removed, and the copies and the state of a member-access source in the mirror,
over the fake Slack and the recording document fakes of the Slack sync tests."""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from collections.abc import AsyncIterator
from datetime import datetime, timedelta
from typing import Any

import pytest

from server.auth.directory import ClassificationUnavailable
from server.clients import upstream_draw
from server.code.app.index import pass_budget
from server.core import ttl_cache
from server.knowledge.app import (
    private_sync,
    source_sync,
    source_sync_mirror,
    source_sync_slack,
)
from server.knowledge.app import sources as app
from server.knowledge.domain import access_list
from server.knowledge.domain import slack as slack_domain
from server.knowledge.domain import sources as domain
from server.knowledge.domain.sources import KnowledgeSource
from server.settings import settings
from tests.unit import test_knowledge_source_slack
from tests.unit.slack_fake import TEAM, refused
from tests.unit.test_knowledge_source_slack import (
    TITLE,
    _ran,
    _record,
    _stored,
    _turn,
    _update,
    _World,
)
from tests.unit.test_knowledge_source_slack import fake as fake  # the fixtures
from tests.unit.test_knowledge_source_slack import world as world
from tests.unit.test_knowledge_source_slack_follow import _confirm
from tests.unit.test_knowledge_source_sync_slack import DAY, _Docs, _thread
from tests.unit.test_knowledge_source_sync_slack import docs as docs
from tests.unit.test_slack_private_options import MEMBERS, MIRROR, NAMESPACE, SECRET, _added
from tests.unit.test_slack_private_options import private as private

ANN, BOT, GONE, UNCONFIRMED, APP = "U0000ANN1", "U0000BOT1", "U0000GON1", "U0000UNC1", "U0000APP1"
CAT = "U0000CAT1"
# A second private channel, after #secret-project in id order.
OTHER = "G0123TWO1"


class _Mirror:
    """What a member-access turn does in the mirror: the lists it rewrites, each copy's
    list as stored (`held`, read back with the copies), the listing rows it records and
    the start each carries, and each read of the storage authority's lists
    (`committed`). `owed` answers `publications_owed` in turn, '' once spent; `hidden`
    copies are not among those read, as one ClickHouse does not have yet."""

    def __init__(self) -> None:
        self.lists: list[dict[str, access_list.AccessList]] = []
        self.held: dict[str, str] = {}
        self.listings: list[tuple[str, str]] = []
        self.started: list[Any] = []
        self.unwritten: set[str] = set()
        self.owed: list[str] = []
        self.hidden: set[str] = set()
        self.committed: list[list[str]] = []

    def hold(self, uri: str, *emails: str) -> None:
        """A stored copy's list, as an earlier turn wrote it."""
        self.held[uri] = access_list.to_json(access_list.AccessList(emails=emails))


@pytest.fixture
def mirror(
    world: _World, docs: _Docs, private: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> _Mirror:
    m = _Mirror()
    monkeypatch.setattr(source_sync, "store", world.store)

    @contextlib.asynccontextmanager
    async def _costs(
        org: str, namespace: str, worker: str, *, source_id: str
    ) -> AsyncIterator[None]:
        # The mirror's spend is booked to the source, which its catalogue card sums.
        assert (namespace, source_id) == (MIRROR, src_id())
        yield

    async def _write_lists(src: KnowledgeSource, lists: dict[str, Any]) -> set[str]:
        assert src.mirror == MIRROR
        m.lists.append(dict(lists))
        if not m.unwritten:
            m.held |= {uri: access_list.to_json(acl) for uri, acl in lists.items()}
        return set(m.unwritten)

    async def _owed(org: str, namespace: str, suffix: str) -> str:
        assert (namespace, suffix) == (MIRROR, domain.mirror_uri_suffix(src_id()))
        return m.owed.pop(0) if m.owed else ""

    async def _committed(org: str, namespace: str, uris: list[str]) -> dict[str, str]:
        m.committed.append(list(uris))
        return {}

    async def _record(org: str, namespace: str, source_id: str, name: str, started: Any) -> None:
        m.listings.append((namespace, source_id))
        m.started.append(started)

    async def _every_copy(org: str, namespace: str, tag: str) -> list[dict[str, str]]:
        copies = await docs.every_copy(org, namespace, tag)
        return [
            c | {"access_json": m.held.get(c["source_uri"], "")}
            for c in copies
            if c["source_uri"] not in m.hidden
        ]

    write_item = docs.write_item

    async def _write_item(src: KnowledgeSource, f: Any, item: Any, **kw: Any) -> bool:
        if "permissions" in kw:
            m.held[item.meta.address] = access_list.to_json(kw["permissions"])
        return await write_item(src, f, item, **kw)

    def src_id() -> str:
        return _stored(world).source_id

    monkeypatch.setattr(private_sync, "mirror_costs", _costs)
    monkeypatch.setattr(source_sync_mirror, "write_lists", _write_lists)
    monkeypatch.setattr(source_sync_slack.documents, "publications_owed", _owed)
    monkeypatch.setattr(source_sync_slack.documents, "committed_lists", _committed)
    monkeypatch.setattr(source_sync_mirror.mirror_store, "record_listing", _record)
    monkeypatch.setattr(source_sync_slack.discussion_writes, "write_item", _write_item)
    world.store.every_copy = _every_copy  # type: ignore[attr-defined]
    people = {
        ANN: {"id": ANN, "is_email_confirmed": True, "profile": {"email": "ann@example.com"}},
        CAT: {"id": CAT, "is_email_confirmed": True, "profile": {"email": "cat@example.com"}},
        BOT: {
            "id": BOT,
            "is_bot": True,
            "is_email_confirmed": True,
            "profile": {"email": "b@x.io"},
        },
        GONE: {
            "id": GONE,
            "deleted": True,
            "is_email_confirmed": True,
            "profile": {"email": "g@x.io"},
        },
        UNCONFIRMED: {"id": UNCONFIRMED, "profile": {"email": "u@example.com"}},
        APP: {
            "id": APP,
            "is_app_user": True,
            "is_email_confirmed": True,
            "profile": {"email": "p@x.io"},
        },
    }
    world.slack.users.update(people)
    world.slack.members[SECRET] = [ANN, CAT, BOT, GONE, UNCONFIRMED, APP]
    source_sync_slack._IDENTITIES.clear()
    source_sync_slack._DIRECTORIES.clear()
    return m


class _Clock:
    """`time` as the Slack turn, its pass's budget and the process caches read it: the
    draws' clock, which each wait for Slack's tier moves, plus `ahead`, the time the
    test lets pass between turns."""

    def __init__(self) -> None:
        self.ahead = 0.0

    def monotonic(self) -> float:
        return upstream_draw._monotonic() + self.ahead

    def __getattr__(self, name: str) -> Any:
        return getattr(time, name)


@pytest.fixture
def paced(world: _World, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch) -> _Clock:
    """Turns in the mirrored phase of a pass at the default settings, whose member reads
    wait for Slack's tiers on the draws' clock (`_Clock`); `world.advance` moves it."""
    clock = _Clock()
    for module in (pass_budget, source_sync, source_sync_slack, ttl_cache):
        monkeypatch.setattr(module, "time", clock)

    def _pass(left: int = 40) -> source_sync.Pass:
        whole = source_sync._budget()
        return source_sync.Pass(budget=whole.phase(1 - source_sync._MIRROR_SHARE), left=left)

    monkeypatch.setattr(test_knowledge_source_slack, "_pass", _pass)
    advance = world.advance

    def _advance(seconds: float) -> None:
        advance(seconds)
        clock.ahead += seconds

    monkeypatch.setattr(world, "advance", _advance)
    return clock


def _workspace(world: _World, size: int, every: int) -> list[str]:
    """A workspace of `size` people with confirmed emails, every `every`-th of them a
    member of #secret-project: their emails, sorted."""
    people = [f"U{i:08d}" for i in range(size)]
    world.slack.users.update(
        {
            u: {"id": u, "is_email_confirmed": True, "profile": {"email": f"{u.lower()}@x.io"}}
            for u in people
        }
    )
    world.slack.members[SECRET] = people[::every]
    return sorted(f"{u.lower()}@x.io" for u in people[::every])


def _requests(world: _World, method: str) -> list[str]:
    return [
        str(r.url.params.get("channel"))
        for r in world.slack.requests
        if r.url.path.endswith(method)
    ]


def _own(world: _World, src: KnowledgeSource) -> dict[str, Any]:
    return json.loads(world.store.states[src.source_id]["detail"])


def _put(docs: _Docs, mirror: _Mirror, src: KnowledgeSource, at: datetime, *emails: str) -> str:
    """A thread of #secret-project an earlier turn stored, its list naming `emails`: its
    address."""
    ts = slack_domain.ts_of(at)
    uri = domain.mirror_uri(slack_domain.thread_address(TEAM, SECRET, ts), src.source_id)
    docs.put(uri, f"{SECRET}/{ts}")
    mirror.hold(uri, *emails)
    return uri


def _read_followed(
    world: _World, docs: _Docs, monkeypatch: pytest.MonkeyPatch
) -> tuple[KnowledgeSource, str]:
    """A member-access source whose follow item reads #secret-project, confirmed and read
    with one thread written: the source and that thread's copy."""
    _added(world, MEMBERS, items=[{"type": "follow", "include": ["secret-*"]}])
    src = _stored(world)
    _turn(world, src, monkeypatch)
    world.advance(3600)
    _confirm(world, monkeypatch, SECRET)
    _thread(world, SECRET, world.now[0], [world.now[0]])
    world.advance(900)
    _turn(world, src, monkeypatch)
    [written] = docs.written()
    return src, written


def _unlisted(world: _World, listing: str) -> None:
    """The next turn's follow listing does not show #secret-project: it fails, or misses
    the channel, whose own lookup fails too, so nothing settles it."""
    if listing == "failed":
        world.slack.queue("users.conversations", refused("internal_error"))
    else:
        world.slack.channels[SECRET]["is_member"] = False
        world.slack.queue("conversations.info", refused("internal_error"))


def _spend_after_one_channel(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    """The member reads' phase spent once a turn read one channel's members, every
    member's identity already known, so a channel's reads ask the phase once."""
    for member in (ANN, CAT, BOT, GONE, UNCONFIRMED, APP):
        email = f"{member[5:8].lower()}@example.com" if member in (ANN, CAT) else ""
        who = slack_domain.MemberIdentity(email=email, human=bool(email))
        source_sync_slack._IDENTITIES.put((TEAM, member), (who, time.monotonic()))
    real = source_sync_slack.PassBudget.phase

    class _Spent:
        def exhausted(self) -> bool:
            return bool(_requests(world, "conversations.members"))

    def _phase(self: Any, share_left: float) -> Any:
        if share_left == source_sync_slack.MEMBERS_SHARE_LEFT:
            return _Spent()
        return real(self, share_left)

    monkeypatch.setattr(source_sync_slack.PassBudget, "phase", _phase)


def test_a_channel_list_holds_its_human_members_confirmed_emails(
    world: _World, docs: _Docs, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch
) -> None:
    _added(world, MEMBERS)
    src = _stored(world)
    ts = _thread(world, SECRET, DAY, [DAY + timedelta(minutes=5)])
    result = _turn(world, src, monkeypatch)
    assert result.status == "ok" and result.mirror == MIRROR
    want = access_list.AccessList(emails=("ann@example.com", "cat@example.com"))
    # The copy is written under the source's suffix, with the channel's list.
    uri = slack_domain.thread_address(TEAM, SECRET, ts)
    assert docs.written()[0] == domain.mirror_uri(uri, src.source_id)
    assert slack_domain.parse_address(docs.written()[0]) == slack_domain.parse_address(uri)
    assert docs.items[0][2]["permissions"] == want
    entry = _own(world, src)["slack_channels"][SECRET]
    assert (entry["acl_state"], entry["members_count"]) == ("ok", "6")
    # A turn that read every channel's members and wrote every list records the listing
    # row in the mirror, from the turn's start.
    assert mirror.listings == [(MIRROR, src.source_id)]
    assert mirror.started == [world.now[0]]
    # The state is under the mirror; the namespace row names no channel.
    assert SECRET not in world.store.states["eng-slack"]["detail"]
    # Members are read before the history, and a few identities one by one.
    methods = world.slack.methods()
    assert methods.index("conversations.members") < methods.index("conversations.history")
    assert "users.list" not in methods


def test_a_failed_members_read_leaves_every_list_unread_and_writes_no_listing(
    world: _World, docs: _Docs, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch
) -> None:
    _added(world, MEMBERS)
    src = _stored(world)
    stored = _put(docs, mirror, src, DAY, "ann@example.com")
    _turn(world, src, monkeypatch)
    world.advance(900)
    world.slack.queue("conversations.members", refused("internal_error"))
    result = _turn(world, src, monkeypatch)
    assert result.status == "failed"
    assert mirror.lists[-1] == {stored: access_list.UNREAD}
    assert _own(world, src)["slack_channels"][SECRET]["acl_state"] == "unread"
    assert len(mirror.listings) == 1
    assert _requests(world, "conversations.history") == []


@pytest.mark.parametrize(
    ("method", "listed"), [("conversations.info", False), ("conversations.members", True)]
)
def test_a_channel_whose_members_were_never_read_holds_nothing_back(
    world: _World,
    docs: _Docs,
    mirror: _Mirror,
    monkeypatch: pytest.MonkeyPatch,
    method: str,
    listed: bool,
) -> None:
    """Fails when a channel whose members no turn read yet holds the listing back on a
    failed check or members read: no history of it was read, so no copy of it holds a
    list, and the source's other channels stay readable."""
    world.slack.channel(OTHER, "secret-two", private=True)
    world.slack.members[OTHER] = [CAT]
    _added(world, MEMBERS, items=[{"type": "channel", "id": c} for c in (SECRET, OTHER)])
    src = _stored(world)
    # Missing from the app's listing, the channel is looked up alone.
    world.slack.channels[SECRET]["is_member"] = listed
    world.slack.queue(method, refused("internal_error"))
    _turn(world, src, monkeypatch)
    assert _requests(world, "conversations.members")[-1] == OTHER
    assert _own(world, src)["slack_channels"][SECRET]["acl_state"] == "unread"
    assert mirror.listings == [(MIRROR, src.source_id)]


def test_a_channel_past_the_list_limit_reads_no_history_and_its_copies_admit_nobody(
    world: _World, docs: _Docs, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "knowledge_source_acl_max_entries", 3)
    _added(world, MEMBERS)
    src = _stored(world)
    stored = _put(docs, mirror, src, DAY, "ann@example.com")
    _thread(world, SECRET, DAY + timedelta(hours=1), [])
    result = _turn(world, src, monkeypatch)
    assert result.status == "failed"
    assert _own(world, src)["slack_channels"][SECRET]["acl_state"] == "members_over_limit"
    assert _requests(world, "conversations.history") == []
    assert _requests(world, "users.info") == []
    assert mirror.lists[-1] == {stored: access_list.UNREAD}
    # A list that admits nobody is current: the listing still lands, so a channel that
    # stays past the limit leaves the source's other channels readable.
    assert mirror.listings == [(MIRROR, src.source_id)]


def test_a_member_who_leaves_drops_from_every_copy_at_the_next_turn(
    world: _World, docs: _Docs, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch
) -> None:
    _added(world, MEMBERS)
    src = _stored(world)
    _thread(world, SECRET, DAY, [DAY + timedelta(minutes=5)])
    _turn(world, src, monkeypatch)
    written = docs.written()[0]
    # An unchanged list writes nothing again.
    _turn(world, src, monkeypatch)
    assert all(written not in lists for lists in mirror.lists)
    world.slack.members[SECRET] = [ANN]
    _turn(world, src, monkeypatch)
    assert mirror.lists[-1] == {written: access_list.AccessList(emails=("ann@example.com",))}
    assert len(mirror.listings) == 3
    # A list left unwritten keeps its digest, so the next turn writes it, and no listing.
    world.slack.members[SECRET] = [CAT]
    mirror.unwritten = {"busy"}
    _turn(world, src, monkeypatch)
    assert len(mirror.listings) == 3
    mirror.unwritten = set()
    _turn(world, src, monkeypatch)
    assert mirror.lists[-1] == {written: access_list.AccessList(emails=("cat@example.com",))}
    assert len(mirror.listings) == 4


@pytest.mark.parametrize("owed", [["owed"], ["", "parked"]])
def test_a_publication_owed_at_the_read_or_the_end_writes_no_listing(
    world: _World, docs: _Docs, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch, owed: list[str]
) -> None:
    _added(world, MEMBERS)
    mirror.owed = owed
    result = _turn(world, _stored(world), monkeypatch)
    assert mirror.listings == []
    assert "publication:" in result.note
    # The cycle stays where it was: the lists read count for nothing.
    assert (result.kind_state["lists_cursor"], result.kind_state["lists_since"]) == ("", "")


def test_a_copy_owed_when_the_copies_are_read_is_rewritten_once_it_lands(
    world: _World, docs: _Docs, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a turn that did not see a copy (its publication owed when the copies
    were read) leaves it out of every later rewrite: a member who left keeps finding it
    under a listing that vouches for every list."""
    _added(world, MEMBERS)
    src = _stored(world)
    stored = _put(docs, mirror, src, DAY, "ann@example.com", "cat@example.com")
    _turn(world, src, monkeypatch)
    assert len(mirror.listings) == 1
    world.slack.members[SECRET] = [ANN]
    mirror.hidden, mirror.owed = {stored}, ["owed", ""]
    _turn(world, src, monkeypatch)
    assert all(stored not in lists for lists in mirror.lists)
    assert len(mirror.listings) == 1
    mirror.hidden = set()
    _turn(world, src, monkeypatch)
    assert mirror.lists[-1] == {stored: access_list.AccessList(emails=("ann@example.com",))}
    assert len(mirror.listings) == 2


def test_the_stored_lists_are_compared_a_batch_at_a_time(
    world: _World, docs: _Docs, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a turn reads every copy's list from the storage authority in one
    statement, however many copies the source holds."""
    monkeypatch.setattr(source_sync_mirror, "REWRITE_BATCH", 2)
    _added(world, MEMBERS)
    src = _stored(world)
    stored = [
        _put(docs, mirror, src, DAY + timedelta(hours=h), "ann@example.com") for h in range(3)
    ]
    _turn(world, src, monkeypatch)
    assert [len(uris) for uris in mirror.committed] == [2, 1]
    assert sorted(u for uris in mirror.committed for u in uris) == sorted(stored)
    want = access_list.AccessList(emails=("ann@example.com", "cat@example.com"))
    assert mirror.lists == [{u: want for u in uris} for uris in mirror.committed]


def test_an_unsearchable_copy_takes_its_channel_s_list(
    world: _World, docs: _Docs, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a copy whose chunks are not live keeps the list of a member who left:
    a fetch by address still reads it."""
    _added(world, MEMBERS)
    src = _stored(world)
    stored = _put(docs, mirror, src, DAY, "ann@example.com", "gone@example.com")
    docs.rows[stored]["searchable"] = ""
    _turn(world, src, monkeypatch)
    want = access_list.AccessList(emails=("ann@example.com", "cat@example.com"))
    assert {stored: want} in mirror.lists
    assert mirror.listings == [(MIRROR, src.source_id)]


def test_a_followed_channel_past_the_follow_limit_admits_nobody(
    world: _World, docs: _Docs, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a followed channel a lower follow limit left out keeps its copies'
    member list: its members are never read again, so a member who left would keep
    finding them under a listing that vouches for every list."""
    world.slack.channel(OTHER, "secret-two", private=True)
    world.slack.members[OTHER] = [ANN, CAT]
    _added(world, MEMBERS, items=[{"type": "follow", "include": ["secret-*"]}])
    src = _stored(world)
    _turn(world, src, monkeypatch)
    world.advance(3600)
    _confirm(world, monkeypatch, SECRET, OTHER)
    _thread(world, OTHER, world.now[0], [world.now[0]])
    world.advance(900)
    _turn(world, src, monkeypatch)
    [written] = docs.written()
    assert slack_domain.parse_address(written).channel_id == OTHER
    # The lower limit keeps #secret-project, first by name, and leaves #secret-two out.
    monkeypatch.setattr(settings, "knowledge_source_follow_max_channels", 1)
    world.advance(900)
    _turn(world, src, monkeypatch)
    assert _own(world, src)["slack_channels"][OTHER]["follow"] == "follow_capped"
    assert mirror.lists[-1] == {written: access_list.UNREAD}
    assert _requests(world, "conversations.members")[-1] == SECRET
    assert len(mirror.listings) == 3


def test_member_reads_past_their_share_go_on_next_turn_and_the_cycle_vouches_from_its_start(
    world: _World, docs: _Docs, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a turn reads every channel's members whatever its share, or when a
    listing row vouches for lists a turn did not read: a channel the reads did not reach
    keeps its copies' lists and gets no history, and the cycle's row carries the start
    of the turn that began it."""
    world.slack.channel(OTHER, "secret-two", private=True)
    world.slack.members[OTHER] = [CAT]
    _added(world, MEMBERS, items=[{"type": "channel", "id": c} for c in (SECRET, OTHER)])
    src = _stored(world)
    _thread(world, OTHER, DAY, [])
    _spend_after_one_channel(world, monkeypatch)
    started = world.now[0]
    first = _turn(world, src, monkeypatch)
    assert _requests(world, "conversations.members") == [SECRET]
    assert OTHER not in _requests(world, "conversations.history")
    assert first.kind_state["lists_cursor"] == OTHER
    assert mirror.listings == []
    world.slack.requests.clear()
    world.advance(900)
    _turn(world, src, monkeypatch)
    assert _requests(world, "conversations.members") == [OTHER]
    assert OTHER in _requests(world, "conversations.history")
    assert mirror.started == [started]


def test_a_channel_of_hundreds_of_members_is_vouched_at_every_turn_at_the_default_settings(
    world: _World, docs: _Docs, mirror: _Mirror, paced: _Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a channel with more members than its turn's member reads look up one by
    one never completes its list, or when its identities age out before they are read
    again: the turn reads the workspace's directory, each turn's cycle completes, and the
    listing is never older than one sync interval, well within
    knowledge_source_acl_stale_seconds."""
    emails = _workspace(world, 2500, 8)
    _added(world, MEMBERS)
    src = _stored(world)
    stored = _put(docs, mirror, src, DAY, "ann@example.com")
    starts, directory_reads = [], []
    for _ in range(6):
        starts.append(world.now[0])
        _turn(world, src, monkeypatch)
        directory_reads.append(world.slack.methods().count("users.list"))
        world.advance(settings.knowledge_source_sync_interval_seconds)
    assert mirror.started == starts
    assert mirror.lists == [{stored: access_list.AccessList(emails=tuple(emails))}]
    # Read whole at the first turn, and again once half the stale bound passed.
    assert directory_reads == [3, 0, 3, 0, 3, 0]
    assert all("users.info" not in r.url.path for r in world.slack.requests)


def test_identities_a_turn_does_not_reach_are_left_out_and_read_by_the_next(
    world: _World, docs: _Docs, mirror: _Mirror, paced: _Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a list waits for every identity of its channel: a turn whose member
    reads end inside a large workspace's directory leaves out the members it did not
    reach, which narrows the list, and the listing still lands; the next turn reads on
    from where the directory read stopped."""
    emails = _workspace(world, 12_000, 40)
    _added(world, MEMBERS)
    src = _stored(world)
    stored = _put(docs, mirror, src, DAY, "ann@example.com")
    held: list[int] = []
    cursors: list[str] = []
    for _ in range(3):
        result = _turn(world, src, monkeypatch)
        held.append(len(mirror.lists[-1][stored].emails))
        cursors += [
            r.url.params.get("cursor", "0")
            for r in world.slack.requests
            if "users.list" in str(r.url)
        ]
        world.advance(settings.knowledge_source_sync_interval_seconds)
        if held[-1] < len(emails):
            assert source_sync_slack.IDENTITIES_PENDING in result.note
    assert 0 < held[0] < held[1] < held[2] == len(emails)
    assert mirror.lists[-1] == {stored: access_list.AccessList(emails=tuple(emails))}
    assert len(mirror.listings) == 3
    # The directory is read once over, in order, across the turns.
    assert cursors == [str(page * 1000) for page in range(13)]


def test_a_channel_whose_check_failed_keeps_its_copies_lists_and_holds_the_cycle(
    world: _World, docs: _Docs, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a Slack error in a channel's check rewrites its copies to admit nobody,
    and back at the next good turn, or lets the listing vouch past it: its copies keep
    their lists, the other channels are read, and the cycle goes on from it."""
    world.slack.channel(OTHER, "secret-two", private=True)
    world.slack.members[OTHER] = [CAT]
    _added(world, MEMBERS, items=[{"type": "channel", "id": c} for c in (SECRET, OTHER)])
    src = _stored(world)
    stored = _put(docs, mirror, src, DAY, "ann@example.com")
    _turn(world, src, monkeypatch)
    assert len(mirror.listings) == 1
    world.slack.members[SECRET] = [ANN]
    rewrites = len(mirror.lists)
    # The check looks a channel the app's listing misses up alone: that lookup fails.
    world.slack.channels[SECRET]["is_member"] = False
    world.slack.queue("conversations.info", refused("internal_error"))
    world.advance(900)
    result = _turn(world, src, monkeypatch)
    assert _requests(world, "conversations.members") == [OTHER]
    assert all(stored not in lists for lists in mirror.lists[rewrites:])
    assert (result.kind_state["lists_cursor"], len(mirror.listings)) == (SECRET, 1)
    world.slack.channels[SECRET]["is_member"] = True
    world.advance(900)
    _turn(world, src, monkeypatch)
    assert mirror.lists[-1] == {stored: access_list.AccessList(emails=("ann@example.com",))}
    assert len(mirror.listings) == 2


@pytest.mark.parametrize("listing", ["failed", "missed"])
def test_a_followed_channel_no_listing_showed_keeps_its_copies_lists_and_holds_the_cycle(
    world: _World,
    docs: _Docs,
    mirror: _Mirror,
    monkeypatch: pytest.MonkeyPatch,
    listing: str,
) -> None:
    """Fails when a followed channel that the follow listing did not show, because it
    failed or missed the channel with no lookup settling it, has its copies rewritten to
    admit nobody, and back at the next good turn, under a listing row that vouches for
    them: whether it changed is not known, so its copies keep their lists, the cycle goes
    on from it, and the next turn that reads its members lists it."""
    src, written = _read_followed(world, docs, monkeypatch)
    held = mirror.held[written]
    listings, rewrites = len(mirror.listings), len(mirror.lists)
    _unlisted(world, listing)
    world.advance(900)
    result = _turn(world, src, monkeypatch)
    assert result.kind_state["follow_read"] == ("failed" if listing == "failed" else "ok")
    assert (result.kind_state["lists_cursor"], len(mirror.listings)) == (SECRET, listings)
    world.slack.channels[SECRET]["is_member"] = True
    world.advance(900)
    _turn(world, src, monkeypatch)
    assert all(written not in lists for lists in mirror.lists[rewrites:])
    assert mirror.held[written] == held
    assert len(mirror.listings) == listings + 1


@pytest.mark.parametrize("listing", ["failed", "missed"])
def test_a_followed_channel_that_stays_unlisted_stops_holding_the_listing_back(
    world: _World,
    docs: _Docs,
    mirror: _Mirror,
    monkeypatch: pytest.MonkeyPatch,
    listing: str,
) -> None:
    """Fails when a followed channel that no follow listing shows holds the listing back
    once half of knowledge_source_acl_stale_seconds passed since its members were last
    read, so the last listing could pass that bound: its copies admit nobody, its list is
    unread, and the listing lands."""
    src, written = _read_followed(world, docs, monkeypatch)
    listings = len(mirror.listings)
    half = settings.knowledge_source_acl_stale_seconds // 2
    for wait, more in ((half - 1, 0), (1, 1)):
        world.advance(wait)
        _unlisted(world, listing)
        result = _turn(world, src, monkeypatch)
        assert len(mirror.listings) == listings + more
    assert access_list.from_json(mirror.held[written]) == access_list.UNREAD
    assert result.kind_state["lists_cursor"] == ""
    assert _own(world, src)["slack_channels"][SECRET]["acl_state"] == "unread"


@pytest.mark.parametrize("gone", ["app_removed", "deleted"])
def test_a_followed_channel_the_app_left_admits_nobody_at_once(
    world: _World, docs: _Docs, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch, gone: str
) -> None:
    """Fails when a followed channel whose lookup found the app left keeps its copies'
    lists and holds the listing back until the follow item stops it, or when its copies
    are removed: Slack answers a private channel the app is not in as a deleted one, so
    either is the app gone. Its copies admit nobody at once and the listing lands; the
    second sync without it stops it and retires them, removing nothing."""
    src, written = _read_followed(world, docs, monkeypatch)
    listings = len(mirror.listings)
    if gone == "deleted":
        del world.slack.channels[SECRET]
    else:
        world.slack.channels[SECRET]["is_member"] = False
    world.advance(900)
    _turn(world, src, monkeypatch)
    entry = _own(world, src)["slack_channels"][SECRET]
    assert (entry["follow"], entry["absent_resolutions"]) == ("reading", "1")
    assert access_list.from_json(mirror.held[written]) == access_list.UNREAD
    assert len(mirror.listings) == listings + 1
    world.advance(900)
    _turn(world, src, monkeypatch)
    assert _own(world, src)["slack_channels"][SECRET]["follow"] == "stopped"
    assert (docs.retired, docs.removals) == ([written], [])


@pytest.mark.parametrize("gone", ["app_removed", "deleted"])
def test_a_channel_item_the_app_left_is_stopped_and_its_copies_kept_admitting_nobody(
    world: _World, docs: _Docs, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch, gone: str
) -> None:
    """Fails when a channel item Slack no longer shows the app is removed as deleted:
    Slack answers a private channel the app is not in as a deleted one, so the source
    stops it as the app removed, keeps its copies admitting nobody, and lands the
    listing, with no members or history read of it."""
    world.slack.channel(OTHER, "secret-two", private=True)
    world.slack.members[OTHER] = [CAT]
    _added(world, MEMBERS, items=[{"type": "channel", "id": c} for c in (SECRET, OTHER)])
    src = _stored(world)
    stored = _put(docs, mirror, src, DAY, "ann@example.com")
    _turn(world, src, monkeypatch)
    listings = len(mirror.listings)
    if gone == "deleted":
        del world.slack.channels[SECRET]
    else:
        world.slack.channels[SECRET]["is_member"] = False
    world.slack.requests.clear()
    world.advance(900)
    result = _turn(world, src, monkeypatch)
    assert _own(world, src)["slack_channels"][SECRET]["status"] == "not_in_channel"
    assert (result.status, result.error) == ("failed", "not_in_channel: #secret-project")
    assert docs.removals == []
    assert access_list.from_json(mirror.held[stored]) == access_list.UNREAD
    assert len(mirror.listings) == listings + 1
    assert _requests(world, "conversations.members") == [OTHER]


@pytest.mark.parametrize("failing", ["failed", "missed", "conversations.members"])
def test_a_channel_last_read_past_the_list_limit_holds_nothing_back(
    world: _World,
    docs: _Docs,
    mirror: _Mirror,
    monkeypatch: pytest.MonkeyPatch,
    failing: str,
) -> None:
    """Fails when a channel whose last members read found it past
    knowledge_source_acl_max_entries holds the listing back once no follow listing shows
    it or its members read fails: its copies admit nobody already, so holding keeps
    nothing and only delays the listing of the source's other channels."""
    src, written = _read_followed(world, docs, monkeypatch)
    monkeypatch.setattr(settings, "knowledge_source_acl_max_entries", 3)
    world.advance(900)
    _turn(world, src, monkeypatch)
    assert _own(world, src)["slack_channels"][SECRET]["acl_state"] == "members_over_limit"
    listings = len(mirror.listings)
    if failing == "conversations.members":
        world.slack.queue(failing, refused("internal_error"))
    else:
        _unlisted(world, failing)
    world.advance(900)
    _turn(world, src, monkeypatch)
    assert access_list.from_json(mirror.held[written]) == access_list.UNREAD
    assert len(mirror.listings) == listings + 1


@pytest.mark.parametrize(
    ("method", "listed"), [("conversations.info", False), ("conversations.members", True)]
)
def test_a_channel_that_keeps_failing_stops_holding_the_listing_back_and_admits_nobody(
    world: _World,
    docs: _Docs,
    mirror: _Mirror,
    monkeypatch: pytest.MonkeyPatch,
    method: str,
    listed: bool,
) -> None:
    """Fails when one channel whose check or members read fails on every turn holds the
    listing back for good, or for a count of turns, which at a longer sync interval lets
    the last listing pass knowledge_source_acl_stale_seconds, so every copy of the source
    admits nobody: once half of that bound passed since the channel's members were last
    read, its copies admit nobody, the cycle passes it and the listing lands, and a turn
    that reads its members gives them their list back."""
    world.slack.channel(OTHER, "secret-two", private=True)
    world.slack.members[OTHER] = [CAT]
    _added(world, MEMBERS, items=[{"type": "channel", "id": c} for c in (SECRET, OTHER)])
    src = _stored(world)
    stored = _put(docs, mirror, src, DAY, "ann@example.com")
    _turn(world, src, monkeypatch)
    read_at = _own(world, src)["slack_channels"][SECRET]["members_read_at"]
    assert len(mirror.listings) == 1
    # Missing from the app's listing, the channel is looked up alone.
    world.slack.channels[SECRET]["is_member"] = listed
    half = settings.knowledge_source_acl_stale_seconds // 2
    for wait, listings in ((half - 1, 1), (1, 2)):
        world.advance(wait)
        world.slack.queue(method, refused("internal_error"))
        started = world.now[0]
        result = _turn(world, src, monkeypatch)
        assert len(mirror.listings) == listings
    assert access_list.from_json(mirror.held[stored]) == access_list.UNREAD
    assert mirror.started[-1] == started
    assert result.kind_state["lists_cursor"] == ""
    entry = _own(world, src)["slack_channels"][SECRET]
    assert (entry["acl_state"], entry["members_read_at"]) == ("unread", read_at)
    assert _requests(world, "conversations.members")[-1] == OTHER
    world.slack.channels[SECRET]["is_member"] = True
    world.advance(900)
    _turn(world, src, monkeypatch)
    assert mirror.lists[-1] == {
        stored: access_list.AccessList(emails=("ann@example.com", "cat@example.com"))
    }
    assert _own(world, src)["slack_channels"][SECRET]["acl_state"] == "ok"
    assert len(mirror.listings) == 3


def test_a_hundred_members_of_a_larger_workspace_stay_listed_at_the_default_settings(
    world: _World, docs: _Docs, mirror: _Mirror, paced: _Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a process that has not read the workspace's directory yet reads a
    channel's members one by one with more due than one turn reads that way: at the
    default pacing about IDENTITY_LOOKUPS a turn, so a few dozen of a hundred stay listed
    and the directory's size is never learned. With its size not known the directory is
    read, and the list stays whole at every turn across several stale periods."""
    emails = _workspace(world, 3000, 30)
    _added(world, MEMBERS)
    src = _stored(world)
    stored = _put(docs, mirror, src, DAY, "ann@example.com")
    interval = settings.knowledge_source_sync_interval_seconds
    starts, directory_reads = [], []
    for _ in range(3 * settings.knowledge_source_acl_stale_seconds // interval):
        starts.append(world.now[0])
        _turn(world, src, monkeypatch)
        directory_reads.append(world.slack.methods().count("users.list"))
        world.advance(interval)
    assert mirror.started == starts
    assert mirror.lists == [{stored: access_list.AccessList(emails=tuple(emails))}]
    # Read whole (four pages with the fixture's six people) at the first turn, and again
    # once half the stale bound passed.
    assert directory_reads == [4, 0] * (len(starts) // 2)


def test_members_with_no_identity_kept_are_due_before_those_read_again(
    world: _World, mirror: _Mirror
) -> None:
    """Fails when reads one by one that stop before the end read again identities a list
    already holds while it leaves members out: the members with no identity kept are due
    first, then the half-stale ones, the oldest read first."""
    half = settings.knowledge_source_acl_stale_seconds / 2
    now = time.monotonic()
    who = slack_domain.MemberIdentity(email="a@example.com", human=True)
    for member, age in ((ANN, half), (CAT, half + 60), (BOT, 0)):
        source_sync_slack._IDENTITIES.put((TEAM, member), (who, now - age))
    found, due = source_sync_slack._kept_identities(TEAM, [ANN, BOT, CAT, GONE, APP])
    assert set(found) == {ANN, BOT, CAT}
    assert due == [GONE, APP, CAT, ANN]


def test_a_directory_past_what_the_process_keeps_is_not_read_on_nor_again(
    world: _World, docs: _Docs, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a directory read goes on past the identities the process keeps, which
    evicts those it just read, or when a later turn reads that directory again, the
    people cache's lifetime later included: the read stops once past the cache's bound,
    LOOM_PROCESS_CACHE_ENTRIES's when it sets one, and the members it did not reach or
    its last page evicted are read one by one, then and in every later turn for
    DIRECTORY_TTL_S."""
    # As LOOM_PROCESS_CACHE_ENTRIES=knowledge.slack_member_identities=1500 sizes it.
    monkeypatch.setattr(source_sync_slack._IDENTITIES, "_maxsize", 1500)
    clock = _Clock()
    monkeypatch.setattr(ttl_cache, "time", clock)
    emails = _workspace(world, 3000, 10)
    _added(world, MEMBERS)
    src = _stored(world)
    stored = _put(docs, mirror, src, DAY, "ann@example.com")
    _turn(world, src, monkeypatch)
    methods = world.slack.methods()
    # Two pages of 1,000 reach past 1,500; the members after them, and the 50 among the
    # 500 people the second page evicted, are looked up.
    assert (methods.count("users.list"), methods.count("users.info")) == (2, 150)
    assert mirror.lists[-1] == {stored: access_list.AccessList(emails=tuple(emails))}
    # The size outlives the people cache, so the directory is not read again after it.
    clock.ahead += source_sync_slack.USER_CACHE_TTL_S
    source_sync_slack._IDENTITIES.clear()
    world.slack.requests.clear()
    _turn(world, src, monkeypatch)
    methods = world.slack.methods()
    assert (methods.count("users.list"), methods.count("users.info")) == (0, len(emails))


def test_a_dropped_channel_s_copies_admit_nobody_while_they_wait_to_be_retired(
    world: _World, docs: _Docs, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a dropped channel's copies keep its members' list while the pass's
    document bound leaves them for later turns to retire: the listing would vouch for a
    list no turn reads again."""
    world.slack.channel(OTHER, "secret-two", private=True)
    world.slack.members[OTHER] = [CAT]
    _added(world, MEMBERS, items=[{"type": "channel", "id": c} for c in (SECRET, OTHER)])
    src = _stored(world)
    for minutes in (0, 30):
        at = DAY + timedelta(minutes=minutes)
        _thread(world, OTHER, at, [at + timedelta(minutes=5)])
    _turn(world, src, monkeypatch)
    written = docs.written()
    assert len(written) == 2
    asyncio.run(
        app.handle_knowledge_source_update(_update(remove_items=[{"type": "channel", "id": OTHER}]))
    )
    world.advance(900)
    _turn(world, _stored(world), monkeypatch, left=1)
    [retired] = docs.retired
    [waiting] = [u for u in written if u != retired]
    assert access_list.from_json(mirror.held[waiting]) == access_list.UNREAD
    assert mirror.listings[-1] == (MIRROR, src.source_id)


@pytest.mark.parametrize(
    ("change", "status"),
    [({"private": False}, "channel_public"), ({"external": True}, "channel_external")],
)
def test_a_channel_that_turns_public_or_shared_is_stopped_and_its_copies_removed(
    world: _World,
    docs: _Docs,
    mirror: _Mirror,
    monkeypatch: pytest.MonkeyPatch,
    change: dict[str, bool],
    status: str,
) -> None:
    _added(world, MEMBERS)
    src = _stored(world)
    _thread(world, SECRET, DAY, [DAY + timedelta(minutes=5)])
    _turn(world, src, monkeypatch)
    written = docs.written()[0]
    world.slack.channel(SECRET, "secret-project", **{"private": True, **change})
    rewrites = len(mirror.lists)
    _turn(world, src, monkeypatch)
    assert _own(world, src)["slack_channels"][SECRET]["status"] == status
    assert docs.removals == [("channel_change", [written])]
    # A copy handed to removal is not rewritten first.
    assert all(written not in lists for lists in mirror.lists[rewrites:])


def test_a_waiting_private_channel_gets_no_history_or_members_call(
    world: _World, docs: _Docs, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch
) -> None:
    out = _added(world, MEMBERS, items=[{"type": "follow", "include": ["secret-*"]}])
    src = _stored(world)
    _thread(world, SECRET, DAY, [])
    _turn(world, src, monkeypatch)
    entry = _own(world, src)["slack_channels"][SECRET]
    assert entry["follow"] == "pending_notice"
    assert _requests(world, "conversations.history") == []
    assert _requests(world, "conversations.members") == []
    assert "People who are not members of this channel cannot find them." in out.notice
    # The namespace row keeps when the oldest channel began to wait, and nothing else.
    row = json.loads(world.store.states["eng-slack"]["detail"])
    assert set(row["follow_pending_oldest"]) == {"since"}
    assert SECRET not in json.dumps(row) and "secret-project" not in json.dumps(row)


def test_with_no_channel_waiting_the_namespace_row_holds_no_waiting_time(
    world: _World, docs: _Docs, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch
) -> None:
    _added(world, MEMBERS)
    _turn(world, _stored(world), monkeypatch)
    assert "follow_pending_oldest" not in json.loads(world.store.states["eng-slack"]["detail"])


def test_a_namespace_access_source_keeps_its_longest_waiting_channel_by_its_time_alone(
    world: _World, docs: _Docs, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a namespace-access source's sync state names the private channel that
    waits longest for its notice: the notice-waiting incident, which every viewer of the
    namespace reads, would answer its id and name. The turn and a confirmation keep its
    waiting time alone."""
    world.slack.channel(OTHER, "secret-two", private=True)
    _added(world, NAMESPACE, items=[{"type": "follow", "include": ["secret-*"]}])
    src = _stored(world)

    def waiting() -> tuple[int, set[str]]:
        detail = json.loads(world.store.states["eng-slack"]["detail"])
        return detail["follow_pending_count"], set(detail["follow_pending_oldest"])

    _turn(world, src, monkeypatch)
    assert waiting() == (2, {"since"})
    world.advance(3600)
    _confirm(world, monkeypatch, SECRET)
    assert waiting() == (1, {"since"})


@pytest.mark.parametrize("removed", ["before the turn", "during the turn"])
def test_removing_the_follow_item_clears_the_waiting_time_from_both_rows(
    world: _World, docs: _Docs, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch, removed: str
) -> None:
    """Fails when a member-access source's namespace row keeps the waiting time of a
    follow item removed since: no later turn writes it, so the notice-waiting incident
    and the gauge would name the source for good."""
    world.slack.channel(OTHER, "secret-two", private=True)
    follow = {"type": "follow", "include": ["secret-*"]}
    _added(world, MEMBERS, items=[{"type": "channel", "id": SECRET}, follow])
    src = _stored(world)
    _turn(world, src, monkeypatch)
    row = json.loads(world.store.states["eng-slack"]["detail"])
    assert set(row["follow_pending_oldest"]) == {"since"}
    world.advance(900)
    remove = app.handle_knowledge_source_update(_update(remove_items=[{"type": "follow"}]))
    read = dict(world.store.states["eng-slack"])
    if removed == "before the turn":
        asyncio.run(remove)
        _turn(world, _stored(world), monkeypatch)
    else:
        result = _ran(world, src, monkeypatch)
        asyncio.run(remove)
        _record(world, src, read, result, monkeypatch)
    assert "follow_pending_oldest" not in json.loads(world.store.states["eng-slack"]["detail"])
    own = _own(world, src)
    assert (own["follow_pending_count"], own["follow_pending_oldest"]) == (0, {})


def test_a_namespace_access_source_writes_in_the_namespace_with_no_list(
    world: _World, docs: _Docs, mirror: _Mirror, monkeypatch: pytest.MonkeyPatch
) -> None:
    out = _added(world, NAMESPACE)
    src = _stored(world)
    assert not domain.slack_mirrored(src)
    assert f"access to {TITLE}" in out.notice
    _thread(world, SECRET, DAY, [])
    result = _turn(world, src, monkeypatch)
    assert result.status == "ok" and not result.mirror
    assert "#" not in docs.written()[0]
    assert "permissions" not in docs.items[0][2]
    assert _requests(world, "conversations.members") == []
    assert mirror.listings == []


@pytest.mark.parametrize("stop", ["switch off", "widened", "unread"])
def test_the_switch_off_or_a_namespace_no_longer_restricted_stops_every_turn(
    world: _World,
    docs: _Docs,
    mirror: _Mirror,
    private: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    stop: str,
) -> None:
    """Fails when a pass reads a private source after the operator turned the switch
    off, or once its namespace was made standard again (or its classification cannot be
    read): the copies would then reach readers the namespace's restriction kept out."""
    _added(world, MEMBERS)
    src = _stored(world)

    async def _active(pairs: Any) -> set[Any]:
        return set()

    monkeypatch.setattr(world.store, "inactive_namespaces", _active, raising=False)
    assert asyncio.run(source_sync._usable([src])) == [src]
    if stop == "switch off":
        monkeypatch.setattr(settings, "knowledge_slack_private_channels_enabled", False)
    else:
        private["answer"] = False if stop == "widened" else ClassificationUnavailable("down")
    assert asyncio.run(source_sync._usable([src])) == []


def test_a_member_access_turn_routes_to_the_slack_turn() -> None:
    src = KnowledgeSource(
        org="acme",
        namespace="ns",
        name="s",
        kind="slack",
        source_id="0b0e6a9e-3c1d-4b8e-9f00-5a1b2c3d4e5f",
        access=domain.MIRRORED_ACCESS,
        kind_options=MEMBERS,
    )
    # Before the folder mirror's turn, which cannot read a channel.
    assert source_sync._turn_of(src) is source_sync_slack.turn
    address = slack_domain.thread_address(TEAM, SECRET, "1765627200.000000")
    bound = source_sync.bound_source_uri(src, address)
    assert bound == f"{address}#{src.source_id}"
    assert slack_domain.parse_address(bound) == slack_domain.parse_address(address)
    public = KnowledgeSource(org="acme", namespace="ns", name="p", kind="slack", source_id="x")
    assert source_sync.bound_source_uri(public, address) == address
