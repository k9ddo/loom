"""The catalogue leg of the governance worker (`server.knowledge.app.catalog_leg`): which
card owners it takes and when one is due, the cards it reads at once, a moved card's
scan waiting out the write paths' cached cards, the order it visits owners in, how many
at once, the lease and query tag each visit holds, what a visit reads again under it, the
reads it shares with the sources leg, a card edit that changes no tag, a busy or failed
owner, the budget, and a mirrored source's copies brought at the end of its sync turn
under bounds of their own, whenever the turn ends, its failure noted as its one code."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import time
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from server.code.app.index.pass_budget import PassBudget
from server.core import leases, org_registry
from server.core.ch import current_query_tag
from server.core.errors import OverloadedError
from server.knowledge.app import catalog_leg, catalog_section, catalog_stats, catalog_tags
from server.knowledge.app.catalog_tags import Owner, RetagResult
from server.knowledge.app.source_governance import PassReads
from server.knowledge.domain.card_tag_state import Cursor, OwnerState, tags_pending
from server.knowledge.domain.card_tags import Wanted
from server.knowledge.domain.sources import MIRRORED_ACCESS, KnowledgeSource
from server.knowledge.store import catalog as catalog_store
from server.knowledge.store import sources as source_store
from server.settings import settings
from server.workers import pass_context

ORG, NS = "acme", "support"
NOW = datetime(2026, 1, 5, 12, 0, tzinfo=UTC)
W = Wanted(admin=("team:a",), card_version=2)
MIRROR = "acl-" + "c" * 24


def _source(name: str, **over: Any) -> KnowledgeSource:
    fields: dict[str, Any] = {
        "org": ORG,
        "namespace": NS,
        "name": name,
        "kind": "gdrive",
        "source_id": f"id-{name}",
    }
    return KnowledgeSource(**(fields | over))


def _lease(src: KnowledgeSource) -> str:
    owner = catalog_tags.source_owner(src)
    assert owner is not None
    return owner.lease


def _state(**over: Any) -> OwnerState:
    fields: dict[str, Any] = {"digest": W.digest, "card_version": 2, "checked_at": NOW}
    return OwnerState(**(fields | over))


# ---- when an owner is due


@pytest.mark.parametrize(
    ("state", "due"),
    [
        (None, True),
        (_state(), False),
        (_state(digest="other"), True),
        (_state(pending=True), True),
        (_state(checked_at=None), True),
        (_state(card_version=1), True),  # an edit undone keeps the digest
    ],
)
def test_an_owner_is_due_on_a_moved_card_an_unfinished_scan_or_none(
    state: OwnerState | None, due: bool
) -> None:
    assert catalog_leg.due(W, state, NOW) is due


def test_an_owner_checked_longer_ago_than_the_full_interval_is_due() -> None:
    full = timedelta(seconds=settings.knowledge_source_sync_full_interval_seconds)
    assert not catalog_leg.due(W, _state(checked_at=NOW - full + timedelta(seconds=1)), NOW)
    assert catalog_leg.due(W, _state(checked_at=NOW - full), NOW)


def test_unfinished_owners_go_first_then_the_oldest_check() -> None:
    old, new = _state(checked_at=NOW - timedelta(days=2)), _state()
    pending = _state(pending=True, checked_at=NOW)
    ranked = sorted([new, None, old, pending], key=catalog_leg._order)
    assert ranked == [None, pending, old, new]


@pytest.mark.parametrize(
    ("state", "version", "pending"),
    [
        (None, 0, False),  # no card, no record
        (None, 1, True),  # a card the leg has not recorded
        (_state(), 2, False),
        (_state(), 3, True),  # edited since
        (_state(pending=True), 2, True),
    ],
)
def test_tags_are_pending_while_a_scan_is_unfinished_or_the_card_moved(
    state: OwnerState | None, version: int, pending: bool
) -> None:
    assert tags_pending(state, version) is pending


def test_a_moved_cards_scan_waits_until_no_cached_card_can_be_older() -> None:
    edited = NOW - timedelta(seconds=settings.runtime_overrides_refresh_seconds / 2)
    fresh = dataclasses.replace(W, card_version=int(edited.timestamp() * 10**9))
    assert catalog_leg.waits(fresh, None, NOW)
    assert catalog_leg.waits(fresh, _state(digest="other"), NOW)
    assert catalog_leg.waits(fresh, _state(), NOW)  # the digest it applies, another version
    # A scan of the card it already applies, unfinished or due again, goes on.
    assert not catalog_leg.waits(fresh, _state(pending=True, card_version=fresh.card_version), NOW)
    later = NOW + timedelta(seconds=settings.runtime_overrides_refresh_seconds)
    assert not catalog_leg.waits(fresh, None, later)


def test_a_state_reads_back_as_it_was_written() -> None:
    state = _state(pending=True, cursor=Cursor(NS, "doc://a"))
    assert OwnerState.parse(state.detail()) == state
    assert OwnerState.parse({"card_version": "7", "pending": "yes"}) == OwnerState()


# ---- the pass


def _with_repo(w: Wanted, owner: Owner) -> Wanted:
    """`w` with the repository tag of the registration `owner` carries."""
    src = owner.source
    return dataclasses.replace(w, repo_tag=f"repo:{src.repo}") if src and src.repo else w


class _Leg:
    """The deployment's sources, repository cards and owner states, what moved after the
    pass's first read of them, what the leg asks of each owner, and the leases it takes."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.sources: list[KnowledgeSource] = []
        self.repo_cards: list[dict[str, Any]] = []
        self.inactive: set[tuple[str, str]] = set()
        self.refused: list[str] | None = []
        self.states: dict[tuple[str, str, str], dict[str, Any]] = {}
        self.wanted: dict[str, Wanted] = {}
        # What another writer moved after the pass read the sources, states and cards: a
        # source's registration by name, None once removed.
        self.later_sources: dict[str, KnowledgeSource | None] = {}
        self.later_states: dict[tuple[str, str, str], dict[str, Any]] = {}
        self.later_wanted: dict[str, Wanted] = {}
        self.source_reads = 0
        self.inactive_reads: list[list[tuple[str, str]]] = []
        self.retagged: list[Wanted] = []
        self.busy: set[str] = set()
        self.failing: set[str] = set()
        self.leases: list[str] = []
        self.scanned: list[str] = []
        self.scanned_sources: list[KnowledgeSource | None] = []
        self.gauge: list[int] = []
        self.result = RetagResult(rewritten=3)
        self.card_reads: list[list[str]] = []
        self.batches: list[int | None] = []
        self.pages: list[int | None] = []
        self.budgets: list[PassBudget] = []
        self.tags: list[str] = []
        self.running = 0
        self.most = 0  # owners retagging at once, at most
        self.indexed: list[tuple[str, str]] = []  # namespaces holding index rows
        self.index_refreshed: list[tuple[str, str]] = []
        self.index_retired: list[tuple[str, str]] = []  # refreshed as an inactive namespace

        async def all_active_sources() -> list[KnowledgeSource]:
            self.source_reads += 1
            return list(self.sources)

        async def inactive_namespaces(pairs: Any) -> set[tuple[str, str]]:
            self.inactive_reads.append(list(pairs))
            return {p for p in pairs if p in self.inactive}

        async def repository_cards() -> list[dict[str, Any]]:
            return list(self.repo_cards)

        async def read_owner_states(keys: Any) -> dict[Any, Any]:
            states = self.states | self.later_states if self.card_reads else self.states
            return {k: states[k] for k in keys if k in states}

        async def get_source(org: str, namespace: str, name: str) -> KnowledgeSource | None:
            if name in self.later_sources:
                return self.later_sources[name]
            at = (org, namespace, name)
            return next((s for s in self.sources if (s.org, s.namespace, s.name) == at), None)

        async def work_refused() -> list[str] | None:
            return self.refused

        async def wanted_of(owners: Any) -> list[Wanted]:
            wanted = self.wanted | self.later_wanted if self.card_reads else self.wanted
            self.card_reads.append([o.card_key for o in owners])
            return [_with_repo(wanted.get(o.card_key, W), o) for o in owners]

        async def indexed_namespaces() -> list[tuple[str, str]]:
            return list(self.indexed)

        async def refresh_index(org: str, namespace: str, *, stop_at: float, retired: bool) -> bool:
            (self.index_retired if retired else self.index_refreshed).append((org, namespace))
            return True

        @contextlib.asynccontextmanager
        async def cluster_lease(name: str, *, ttl_s: float) -> AsyncIterator[None]:
            if name in self.busy:
                raise leases.LeaseBusy(name)
            self.leases.append(name)
            yield

        async def retag(
            owner: Owner,
            w: Wanted,
            state: Any,
            budget: PassBudget,
            *,
            batches: int | None = None,
            pages: int | None = None,
        ) -> RetagResult:
            self.scanned.append(owner.card_key)
            self.scanned_sources.append(owner.source)
            self.retagged.append(w)
            self.batches.append(batches)
            self.pages.append(pages)
            self.budgets.append(budget)
            self.tags.append(current_query_tag())
            if owner.card_key in self.failing:
                raise OverloadedError("the copy read failed")
            self.running += 1
            self.most = max(self.most, self.running)
            await asyncio.sleep(0)  # the others start while this one runs
            self.running -= 1
            return dataclasses.replace(self.result)

        monkeypatch.setattr(source_store, "all_active_sources", all_active_sources)
        monkeypatch.setattr(source_store, "inactive_namespaces", inactive_namespaces)
        monkeypatch.setattr(source_store, "get_source", get_source)
        monkeypatch.setattr(catalog_store, "repository_cards", repository_cards)
        monkeypatch.setattr(catalog_store, "read_owner_states", read_owner_states)
        monkeypatch.setattr(catalog_store, "indexed_namespaces", indexed_namespaces)
        monkeypatch.setattr(catalog_section, "refresh_index", refresh_index)
        monkeypatch.setattr(org_registry, "work_refused", work_refused)
        monkeypatch.setattr(catalog_tags, "wanted_of", wanted_of)
        monkeypatch.setattr(catalog_tags, "retag", retag)
        monkeypatch.setattr(leases, "cluster_lease", cluster_lease)
        monkeypatch.setattr(catalog_leg.metrics_gauges, "set_tags_pending", self.gauge.append)
        # The refresh's own tests, a turn's included, are test_catalog_refresh_phase.py.
        monkeypatch.setattr(catalog_leg, "refresh_phase", _no_refresh)
        monkeypatch.setattr(catalog_stats, "require_stats_fleet", _fleet_behind)

    def stored(self, src: KnowledgeSource, state: OwnerState) -> None:
        self.states[(src.org, src.namespace, f"catalog_tags:{src.source_id}")] = state.detail()

    def run(self, seconds: float = 60.0, reads: PassReads | None = None) -> catalog_leg.Tally:
        return asyncio.run(
            catalog_leg.run_once(
                refresh_stop_at=time.monotonic(),
                stop_at=time.monotonic() + seconds,
                reads=reads or PassReads(),
            )
        )


async def _no_refresh(*_: Any, **__: Any) -> None:
    return None


async def _fleet_behind() -> bool:
    return False


@pytest.fixture
def leg(monkeypatch: pytest.MonkeyPatch) -> _Leg:
    monkeypatch.setattr(catalog_leg, "utc_now", lambda: NOW)
    return _Leg(monkeypatch)


def test_the_leg_takes_every_namespace_wide_source_and_repository_set_of_an_active_namespace(
    leg: _Leg,
) -> None:
    leg.sources = [
        _source("decks"),
        _source("notes", credential_mode="worker", kind="pages"),  # a worker's, in the namespace
        _source("private", access=MIRRORED_ACCESS),  # its turn retags it
        _source("away", namespace="archive"),
        _source("other", org="globex"),
    ]
    leg.inactive.add((ORG, "archive"))
    leg.refused = ["globex"]
    leg.repo_cards = [{"org": ORG, "namespace": NS, "card_key": "repo:r1", "version": 1}]
    tally = leg.run()
    assert sorted(leg.scanned) == ["decks", "notes", "repo:r1"]
    read, *visits = leg.card_reads  # every owner's card in one read, then each visit's own
    assert sorted(read) == ["decks", "notes", "repo:r1"]
    assert sorted(visits) == [["decks"], ["notes"], ["repo:r1"]]
    # Each visit's statements carry the leg's query tag, not the worker's.
    assert leg.tags == [catalog_tags.ROUTE] * 3
    assert sorted(leg.leases) == sorted(
        [
            catalog_tags.repository_owner(ORG, NS, "r1").lease,
            _lease(leg.sources[0]),
            _lease(leg.sources[1]),
        ]
    )
    assert (tally.owners, tally.rewritten, tally.pending, tally.behind) == (3, 9, 0, False)
    assert tally.counts() == {
        "tags_rewritten": 9,
        "tags_pending": 0,
        "cards_refreshed": 0,
        "cards_probed": 0,
    }
    assert leg.gauge == [0]


def test_the_active_sources_and_inactive_namespaces_the_sources_leg_read_are_not_read_again(
    leg: _Leg,
) -> None:
    leg.sources = [_source("decks"), _source("away", namespace="archive")]
    leg.inactive.add((ORG, "archive"))
    leg.repo_cards = [{"org": ORG, "namespace": "code", "card_key": "repo:r1", "version": 1}]
    reads = PassReads()
    asyncio.run(reads.active_sources())  # the sources leg's reads
    asyncio.run(reads.inactive_namespaces([(ORG, NS), (ORG, "archive")]))
    leg.run(reads=reads)
    assert sorted(leg.scanned) == ["decks", "repo:r1"]
    assert leg.source_reads == 1
    assert leg.inactive_reads == [[(ORG, "archive"), (ORG, NS)], [(ORG, "code")]]


def test_a_visit_acts_on_what_it_reads_again_under_the_lease(leg: _Leg) -> None:
    """An edit, a sync turn or another replica's visit may move an owner between the
    pass's first read and its visit."""
    done, edited, renamed = _source("done"), _source("edited"), _source("renamed")
    leg.sources = [done, edited, renamed]
    # Another replica brought `done` to its tags after the pass read its state.
    leg.later_states[(ORG, NS, "catalog_tags:id-done")] = _state().detail()
    # `edited`'s card moved a moment ago: its scan waits for the cached cards.
    just = NOW - timedelta(seconds=settings.runtime_overrides_refresh_seconds / 2)
    leg.later_wanted["edited"] = dataclasses.replace(
        W, admin=("team:b",), card_version=int(just.timestamp() * 10**9)
    )
    # `renamed`'s wanted tags moved and settled: its scan brings the new ones.
    leg.later_wanted["renamed"] = dataclasses.replace(W, admin=("team:c",))
    tally = leg.run()
    assert sorted(leg.leases) == sorted(_lease(s) for s in (done, edited, renamed))
    assert leg.scanned == ["renamed"] and leg.retagged == [leg.later_wanted["renamed"]]
    assert (tally.owners, tally.pending, tally.behind) == (1, 1, True)


def test_a_visit_takes_the_registration_it_reads_again_under_the_lease(leg: _Leg) -> None:
    """A `repo` set after the pass read the sources reaches the visit's wanted tags, so
    the visit never brings the copies back to the tag the pass read."""
    decks = _source("decks", repo="0123456789")
    leg.sources = [decks]
    leg.later_sources["decks"] = moved = dataclasses.replace(decks, repo="abcdef0123")
    leg.run()
    assert leg.scanned_sources == [moved]
    assert [w.repo_tag for w in leg.retagged] == ["repo:abcdef0123"]


def test_a_source_removed_or_replaced_since_the_pass_read_it_is_left(leg: _Leg) -> None:
    """Its copies are no longer the owner's: a source re-added under the name has a card,
    a state and a turn of its own."""
    gone, replaced, kept = _source("gone"), _source("replaced"), _source("kept")
    leg.sources = [gone, replaced, kept]
    leg.later_sources["gone"] = None
    leg.later_sources["replaced"] = dataclasses.replace(replaced, source_id="id-again")
    tally = leg.run()
    assert sorted(leg.leases) == sorted(_lease(s) for s in (gone, replaced, kept))
    assert leg.scanned == ["kept"]
    assert (tally.owners, tally.pending, tally.behind) == (1, 0, False)


def test_a_shut_cell_gate_takes_no_owner(leg: _Leg) -> None:
    leg.sources = [_source("decks")]
    leg.refused = None
    leg.run()
    assert leg.scanned == [] and leg.leases == []


def test_an_owner_not_due_takes_no_lease_and_a_card_edit_alone_is_scanned_once_settled(
    leg: _Leg,
) -> None:
    """An edit undone within the cache window leaves the digest the leg applied, and a
    copy a process stamped from the version between: a moved card version is scanned
    for, once no cached card can be older."""
    quiet, settled, undone = _source("quiet"), _source("settled"), _source("undone")
    leg.sources = [quiet, settled, undone]
    leg.stored(quiet, _state())
    leg.stored(settled, _state(card_version=1))
    leg.stored(undone, _state(card_version=1))
    just = NOW - timedelta(seconds=settings.runtime_overrides_refresh_seconds / 2)
    leg.wanted["undone"] = dataclasses.replace(W, card_version=int(just.timestamp() * 10**9))
    tally = leg.run()
    assert leg.scanned == ["settled"] and leg.leases == [_lease(settled)]
    assert (tally.owners, tally.pending, tally.behind) == (1, 1, True)


def test_the_index_lane_refreshes_each_namespace_of_a_source_or_of_index_rows(
    leg: _Leg,
) -> None:
    """Fails when a namespace whose last source was removed keeps its lines, when the
    lane indexes the sources of an inactive namespace, or when it reaches an org that
    takes no work."""
    leg.sources = [
        _source("decks"),
        _source("notes", namespace="sales"),
        _source("away", namespace="archive"),
        _source("other", org="globex"),
    ]
    leg.indexed = [(ORG, NS), (ORG, "emptied"), ("globex", NS)]
    leg.inactive.add((ORG, "archive"))
    leg.refused = ["globex"]
    leg.run()
    assert sorted(leg.index_refreshed) == [(ORG, "emptied"), (ORG, "sales"), (ORG, NS)]
    assert leg.index_retired == []


def test_an_inactive_namespace_holding_index_rows_is_refreshed_as_retired(leg: _Leg) -> None:
    """Fails when the lines of a namespace whose directory row is inactive (such as one a
    build without the index erased) are never tombstoned and purged, or when the lane
    refreshes them as a namespace that still has cards."""
    leg.sources = [_source("decks")]
    leg.indexed = [(ORG, NS), (ORG, "erased"), ("globex", "erased")]
    leg.inactive |= {(ORG, "erased"), ("globex", "erased")}
    leg.refused = ["globex"]
    leg.run()
    assert (leg.index_refreshed, leg.index_retired) == ([(ORG, NS)], [(ORG, "erased")])


def test_the_index_lane_starts_where_the_last_pass_ran_out_of_time(
    leg: _Leg, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a pass that runs out of time leaves the same namespaces behind on every
    pass: the next one starts at the first namespace it did not reach, in name order, and
    goes round. A pass that reached every namespace leaves the cursor as it was, and one
    whose namespace is gone starts at the next after it."""
    clock = [0.0]
    monkeypatch.setattr(catalog_leg, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    stub = catalog_section.refresh_index

    async def a_second_each(org: str, namespace: str, *, stop_at: float, retired: bool) -> bool:
        clock[0] += 1
        return await stub(org, namespace, stop_at=stop_at, retired=retired)

    monkeypatch.setattr(catalog_section, "refresh_index", a_second_each)
    leg.sources = [_source(f"s-{ns}", namespace=ns) for ns in ("e", "c", "a", "d", "b")]

    def lane(cursor: str, seconds: float) -> tuple[str, str]:
        """The namespaces one pass's lane refreshed, resuming from `cursor` with time for
        `seconds` refreshes, and the cursor the supervisor keeps after it."""
        leg.index_refreshed.clear()
        clock[0] = 0.0
        ctx = pass_context.begin(catalog_leg.WORKER, resume_cursor=cursor)
        try:
            asyncio.run(
                catalog_leg.index_lane(PassReads(), [], stop_at=seconds, tally=catalog_leg.Tally())
            )
        finally:
            pass_context.clear()
        return "".join(ns for _, ns in leg.index_refreshed), ctx.cursor or cursor

    first, cursor = lane("", 2.5)
    assert first == "abc" and json.loads(cursor) == {catalog_leg.INDEX_CURSOR: [ORG, "d"]}
    second, cursor = lane(cursor, 2.5)
    assert second == "dea" and json.loads(cursor) == {catalog_leg.INDEX_CURSOR: [ORG, "b"]}
    whole, kept = lane(cursor, 10)
    assert whole == "bcdea" and kept == cursor
    gone = json.dumps({catalog_leg.INDEX_CURSOR: [ORG, "bb"]})
    assert lane(gone, 10)[0] == "cdeab"
    assert lane("not a cursor", 10)[0] == "abcde"


def test_a_busy_source_or_a_failed_one_leaves_the_rest_and_marks_the_pass_behind(
    leg: _Leg, monkeypatch: pytest.MonkeyPatch
) -> None:
    noted: list[str] = []
    monkeypatch.setattr(pass_context, "note_failure", lambda e, what="": noted.append(what))
    busy, broken, fine = _source("busy"), _source("broken"), _source("fine")
    leg.sources = [busy, broken, fine]
    leg.busy.add(_lease(busy))
    leg.failing.add("broken")
    tally = leg.run()
    assert leg.scanned == ["broken", "fine"] and noted == ["catalog retag"]
    assert (tally.owners, tally.pending, tally.behind) == (1, 2, True)
    assert leg.gauge == [2]


def test_a_failed_card_read_fails_the_leg_before_any_owner(leg: _Leg) -> None:
    """The cards are one read across orgs: the worker notes its failure."""
    leg.sources = [_source("decks")]

    async def failed(owners: Any) -> list[Wanted]:
        raise OverloadedError("the card read failed")

    with pytest.MonkeyPatch.context() as m:
        m.setattr(catalog_tags, "wanted_of", failed)
        with pytest.raises(OverloadedError):
            leg.run()
    assert leg.scanned == [] and leg.leases == []


def test_at_most_the_concurrency_bound_of_owners_run_at_once(leg: _Leg) -> None:
    leg.sources = [_source(f"s{n}") for n in range(catalog_leg.CATALOG_CONCURRENCY * 3)]
    tally = leg.run()
    assert tally.owners == len(leg.sources)
    assert leg.most == catalog_leg.CATALOG_CONCURRENCY


def test_a_new_digest_waits_for_the_cached_cards_and_counts_pending(
    leg: _Leg,
) -> None:
    edited, settled = _source("edited"), _source("settled")
    leg.sources = [edited, settled]
    just = NOW - timedelta(seconds=settings.runtime_overrides_refresh_seconds / 2)
    leg.wanted["edited"] = dataclasses.replace(
        W, admin=("team:b",), card_version=int(just.timestamp() * 10**9)
    )
    tally = leg.run()
    assert leg.scanned == ["settled"] and leg.leases == [_lease(settled)]
    assert (tally.pending, tally.behind) == (1, True)


def test_an_owner_left_pending_marks_the_pass_behind(leg: _Leg) -> None:
    leg.sources = [_source("big")]
    leg.result = RetagResult(rewritten=200, busy=2, pending=True)
    tally = leg.run()
    assert (tally.owners, tally.pending, tally.behind) == (1, 1, True)


def test_no_owner_starts_past_the_budget(leg: _Leg, monkeypatch: pytest.MonkeyPatch) -> None:
    never, quiet, moved, stale = (_source(n) for n in ("never", "quiet", "moved", "stale"))
    leg.sources = [never, quiet, moved, stale]
    leg.stored(quiet, _state())
    leg.stored(moved, _state(digest="other"))  # due, though its last scan finished
    leg.stored(stale, _state(card_version=1))  # its card's version alone moved
    monkeypatch.setattr(PassBudget, "exhausted", lambda self: True)
    tally = leg.run()
    assert leg.scanned == [] and leg.leases == []
    assert (tally.behind, tally.pending) == (True, 3)  # the three due owners


def test_pending_and_new_owners_are_visited_first(
    leg: _Leg, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(catalog_leg, "CATALOG_CONCURRENCY", 1)
    old, pending, new = _source("old"), _source("pending"), _source("new")
    leg.sources = [old, pending, new]
    stale = NOW - timedelta(days=30)
    leg.stored(old, _state(checked_at=stale))
    leg.stored(pending, _state(pending=True))
    leg.run()
    assert leg.scanned == ["new", "pending", "old"]


# ---- a mirrored source's turn


def _turn(src: KnowledgeSource, pass_left: float = 300.0) -> None:
    """The retag at the end of `src`'s turn, `pass_left` seconds before the pass's end."""
    asyncio.run(catalog_leg.in_turn(src, pass_end=time.monotonic() + pass_left))


def test_a_mirrored_turn_brings_its_copies_in_the_mirror_under_its_own_bounds(leg: _Leg) -> None:
    src = _source("private", access=MIRRORED_ACCESS, mirror=MIRROR)
    _turn(src)
    assert leg.scanned == ["private"] and leg.leases == []  # the turn holds the lease
    assert leg.batches == [catalog_leg.TURN_BATCHES] and leg.tags == [catalog_tags.ROUTE]
    assert leg.pages == [catalog_leg.turn_pages()]
    leg.scanned.clear()
    leg.states[(ORG, MIRROR, "catalog_tags:id-private")] = _state().detail()
    _turn(src)
    assert leg.scanned == []
    leg.states[(ORG, MIRROR, "catalog_tags:id-private")] = _state(card_version=1).detail()
    _turn(src)
    assert leg.scanned == ["private"]


def test_a_turn_that_ends_past_the_start_window_still_retags_for_a_few_seconds(
    leg: _Leg,
) -> None:
    """Its budget starts at the turn's end, whatever the pass's start window left; it never
    reaches within TURN_SECONDS of the pass's end, where the supervisor cuts the pass."""
    src = _source("private", access=MIRRORED_ACCESS, mirror=MIRROR)
    _turn(src)
    [budget] = leg.budgets
    assert not budget.exhausted() and budget.seconds == pytest.approx(catalog_leg.TURN_SECONDS)
    _turn(src, pass_left=catalog_leg.TURN_SECONDS + 1)
    assert leg.budgets[-1].seconds == pytest.approx(1.0, abs=0.1)
    _turn(src, pass_left=catalog_leg.TURN_SECONDS / 2)
    assert leg.budgets[-1].exhausted()


def test_a_turn_reads_enough_pages_to_check_the_largest_mirror_in_one_full_interval() -> None:
    """With a turn each sync pass, and passes at most the interval plus a pass's deadline
    apart, a mirror of `knowledge_source_max_documents` current copies is scanned in full
    within `knowledge_source_sync_full_interval_seconds`."""
    gap = (
        settings.knowledge_source_sync_interval_seconds
        + settings.knowledge_source_sync_max_pass_seconds
    )
    turns = settings.knowledge_source_sync_full_interval_seconds // gap
    pages = catalog_leg.turn_pages()
    assert turns * pages * catalog_tags.SCAN_PAGE >= settings.knowledge_source_max_documents
    assert (turns * (pages - 1)) * catalog_tags.SCAN_PAGE < settings.knowledge_source_max_documents
    assert pages == 5  # at the defaults: 57 turns a day, 10,000 copies a turn


def test_a_failed_turn_retag_is_noted_as_its_one_code_and_raises_nothing(
    leg: _Leg, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Nothing of a mirror leaves its scope: the note names no class or text of the
    failure, as every other failure of a mirrored turn."""
    noted: list[tuple[str, str, str]] = []
    monkeypatch.setattr(
        pass_context,
        "note_failure",
        lambda e, what="": noted.append((what, type(e).__name__, str(e))),
    )
    leg.failing.add("private")  # its retag fails
    _turn(_source("private", access=MIRRORED_ACCESS, mirror=MIRROR))
    assert noted == [("catalog retag", "RuntimeError", "SYNC_FAILED")]
