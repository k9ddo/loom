"""A document vector search through a namespace's vector index
(`server/knowledge/app/vector_index_read.py`): which namespaces a request reads through
their index, the candidate statement and the keyed read, the fallback to the scan, and
what the answer says ranked it.

A defect these fail on: a search that reads an index no fresh `ready` row vouches for,
one of another reset, model or width, or one stamped before a process below the
migration beat; a filtered, oversized or brute-force request sent to an index; a
retired version sent to the keyed read; a short page served as whole; a failed or slow
index read that fails the search or is tried again at once; two lists merged out of
distance order; an answer that does not name the method or the reason; a fallback
counted against a provider; a distance that differs between the two tables; an index
that lost rows since its build counted them served as a whole page; a rescoring bound
checked for fewer candidates than the read asks for; and a fleet read for every org.
"""

from __future__ import annotations

import dataclasses
import json
import math
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server.core.ch import sequential_reads_var
from server.core.past_time import record_bound_ns
from server.core.vectors.index import domain as vi
from server.core.vectors.index import state as index_state
from server.knowledge.app import search, vector_index_read
from server.knowledge.app.search import HybridSearchQuery, hybrid_search
from server.knowledge.domain import vector_index as docs
from server.knowledge.domain.date_range import DateRange
from server.knowledge.domain.docset import DocSetFilter
from server.knowledge.domain.vector_index import DOCUMENT_INDEX
from server.observability import degradations, provider_health
from tests.unit.clickhouse_local import CLICKHOUSE, ddl, run
from tests.unit.clock_fake import ManualClock

ORG, MODEL, WIDTH = "acme", "m", 8
S = index_state.sql(DOCUMENT_INDEX)
NOTE = "knowledge: vector_index_fallback ({})"


def _state(namespace: str = "docs", *, detail: dict[str, Any] | None = None, **over: Any):
    """A namespace's state as the search reads it: `hnsw`, with a `ready` row of the
    newest reset, the model and the width, written twenty seconds ago."""
    held = {"reset": 7, "model": MODEL, "width": WIDTH, "estimate": 2560, **(detail or {})}
    row = {
        "org": ORG,
        "namespace": namespace,
        "method": vi.HNSW,
        "method_age_ms": 3_600_000,
        "reset": 7,
        "reset_pending": 0,
        "build": vi.READY,
        "build_age_ms": 20_000,
        "build_detail": json.dumps(held),
        **over,
    }
    return vi.index_state(row)


class _CH:
    """Answers the candidate statement, the keyed read and the scan, and records each
    with its parameters and settings."""

    def __init__(
        self,
        *,
        candidates: list[dict[str, Any]] | None = None,
        live: list[tuple[str, str, int, int]] | None = None,
        scan: list[dict[str, Any]] | None = None,
        candidate_error: Exception | None = None,
    ) -> None:
        self.candidates = candidates or []
        self.live = live
        self.scan = scan or []
        self.candidate_error = candidate_error
        self.calls: list[tuple[str, str, dict[str, Any], dict[str, Any] | None]] = []

    async def query_all(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        params = params or {}
        if "FROM loom.chunk_vectors" in sql:
            self.calls.append(("candidates", sql, params, settings))
            if self.candidate_error is not None:
                raise self.candidate_error
            return self.candidates[: params["c"]]
        if "IN {keys:" in sql:
            self.calls.append(("keyed", sql, params, settings))
            held = params["keys"] if self.live is None else self.live
            return [_chunk(*key) for key in params["keys"] if key in held]
        self.calls.append(("scan", sql, params, settings))
        rows = [r for r in self.scan if r["namespace"] in params["nss"]]
        return sorted(rows, key=lambda r: r["distance"])[: params["top_k"]]

    def kinds(self) -> list[str]:
        return [kind for kind, *_ in self.calls]

    def of(self, kind: str) -> tuple[str, dict[str, Any], dict[str, Any] | None]:
        (found,) = [call[1:] for call in self.calls if call[0] == kind]
        return found


def _chunk(namespace: str, uri: str, idx: int = 0, version: int = 1) -> dict[str, Any]:
    return {
        "namespace": namespace,
        "source_uri": uri,
        "chunk_idx": idx,
        "doc_version": version,
        "revision": 0,
        "content": f"text of {uri}",
        "context": "",
        "tags": [],
        "chunk_metadata": "{}",
        "ingested_at": None,
        "agent": "writer",
        "session_id": "-",
        "source_class": "asserted",
    }


def _candidate(uri: str, distance: float, *, namespace: str = "docs", retired: int = 0, v: int = 1):
    return {
        "namespace": namespace,
        "source_uri": uri,
        "chunk_idx": 0,
        "doc_version": v,
        "distance": distance,
        "retired": retired,
    }


def _scanned(uri: str, distance: float, namespace: str = "docs") -> dict[str, Any]:
    return {**_chunk(namespace, uri), "distance": distance}


def _q(**over: Any) -> HybridSearchQuery:
    base: dict[str, Any] = {
        "org": ORG,
        "namespaces": ("docs",),
        "embedding_model": MODEL,
        "query_vec": [0.5] * WIDTH,
        "top_k": 10,
    }
    return HybridSearchQuery(**{**base, **over})


@pytest.fixture(autouse=True)
def _clean() -> Any:
    index_state.reset_cache()
    vector_index_read.reset_skips()
    degradations.begin()
    yield
    index_state.reset_cache()
    vector_index_read.reset_skips()
    degradations.begin()


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> ManualClock:
    clock = ManualClock(t=1000.0)
    monkeypatch.setattr(time, "monotonic", clock.monotonic)
    return clock


def _hold(*states: vi.IndexState, below_age_ms: int = 10**12, read_ago_s: float = 0.0) -> None:
    """Put the org's state in the process's caches, as a read `read_ago_s` ago found it."""
    indexed = frozenset(s.namespace for s in states if s.method == vi.HNSW)
    now = time.monotonic()
    index_state._cache[(DOCUMENT_INDEX, ORG)] = (math.inf, index_state._State([], indexed, WIDTH))
    index_state._fleet[DOCUMENT_INDEX] = (now, below_age_ms)
    index_state._verified[(DOCUMENT_INDEX, ORG)] = index_state.Verified(
        {s.namespace: s for s in states}, below_age_ms, now - read_ago_s
    )


async def _search(q: HybridSearchQuery, ch: _CH) -> tuple[list[Any], vector_index_read.Report]:
    with vector_index_read.reporting() as report:
        hits = await hybrid_search(q, ch=ch)  # type: ignore[arg-type]
    return hits, report


async def test_a_ready_stamped_namespace_is_read_through_the_index(clock: ManualClock) -> None:
    """The leg issues the candidate statement and then the keyed read on `loom.chunks`,
    and returns the rows in distance order, each with the candidate's distance."""
    _hold(_state())
    near = [_candidate("doc://b", 0.1), _candidate("doc://c", 0.2), _candidate("doc://a", 0.3)]
    ch = _CH(candidates=near)

    hits, report = await _search(_q(), ch)

    assert ch.kinds() == ["candidates", "keyed"]
    sql, params, settings = ch.of("candidates")
    assert "ORDER BY distance ASC LIMIT {c:UInt32}" in sql
    assert params == {"org": ORG, "idx": ["docs"], "model": MODEL, "q": [0.5] * WIDTH, "c": 80}
    assert settings == {
        "vector_search_with_rescoring": 1,
        "hnsw_candidate_list_size_for_search": 256,
        "max_execution_time": 1,
    }
    sql, params, _ = ch.of("keyed")
    assert "FROM loom.chunks WHERE org = {org:String} AND namespace IN {nss:Array(String)}" in sql
    assert "embedding_dim > 0" in sql and "loom.chunk_supersessions" in sql
    assert params["org"] == ORG and params["nss"] == ["docs"] and params["model"] == MODEL
    assert params["keys"] == sorted(("docs", f"doc://{d}", 0, 1) for d in "abc")
    assert "q" not in params and "top_k" not in params
    assert [(h.source_uri, h.distance) for h in hits] == [
        ("doc://b", 0.1),
        ("doc://c", 0.2),
        ("doc://a", 0.3),
    ]
    assert hits[0].score == pytest.approx(0.9) and hits[0].content == "text of doc://b"
    assert report.vector_methods() == ["hnsw"] and report.vector_index_skipped() == []
    assert degradations.current() == []


async def test_no_method_row_takes_the_scan_and_says_brute_force() -> None:
    """With no state to read, a search is the one statement on `loom.chunks`."""
    ch = _CH(scan=[_scanned("doc://a", 0.4)])

    hits, report = await _search(_q(), ch)

    assert ch.kinds() == ["scan"] and [h.source_uri for h in hits] == ["doc://a"]
    assert report.vector_methods() == ["brute_force"] and report.vector_index_skipped() == []


async def test_a_leg_outside_a_report_records_nothing_and_notes_nothing(clock: ManualClock) -> None:
    """A caller that keeps no report gets the leg and no note in its answer."""
    _hold(_state(build_age_ms=700_000))
    await hybrid_search(_q(), ch=_CH(scan=[_scanned("doc://a", 0.4)]))  # type: ignore[arg-type]
    assert degradations.current() == []


@pytest.mark.parametrize(
    ("over", "below_age_ms", "read_ago_s", "reason"),
    [
        ({"build": vi.BUILDING}, 10**12, 0.0, "building"),
        ({"build": vi.FAILED}, 10**12, 0.0, "building"),
        ({"reset": 8}, 10**12, 0.0, "building"),  # the row names an older reset
        ({"reset_pending": 1}, 10**12, 0.0, "building"),
        ({"detail": {"model": "another"}}, 10**12, 0.0, "building"),
        ({"detail": {"width": WIDTH * 2}}, 10**12, 0.0, "building"),
        ({"build_age_ms": 600_001}, 10**12, 0.0, "unverified"),
        ({"build_age_ms": 590_000}, 10**12, 20.0, "unverified"),  # stale since it was read
        ({}, 10_000, 0.0, "unverified"),  # a process below the migration beat after it
    ],
)
async def test_an_index_no_row_vouches_for_is_not_read(
    clock: ManualClock, over: dict[str, Any], below_age_ms: int, read_ago_s: float, reason: str
) -> None:
    """The search is the scan, the answer names the namespace and the reason, and only
    `unverified` is noted in `degraded`."""
    _hold(_state(**over), below_age_ms=below_age_ms, read_ago_s=read_ago_s)
    ch = _CH(scan=[_scanned("doc://a", 0.4)])

    hits, report = await _search(_q(), ch)

    assert ch.kinds() == ["scan"] and [h.source_uri for h in hits] == ["doc://a"]
    assert report.vector_methods() == ["brute_force"]
    assert report.vector_index_skipped() == [("docs", reason)]
    noted = [NOTE.format(reason)] if reason == "unverified" else []
    assert degradations.current() == noted


async def test_a_stamp_at_the_edge_of_ten_minutes_is_still_read(clock: ManualClock) -> None:
    _hold(_state(build_age_ms=600_000))
    _hits, report = await _search(_q(), _CH(candidates=[_candidate("doc://a", 0.1)]))
    assert report.vector_methods() == ["hnsw"]


async def test_an_unreadable_fleet_is_a_scan_that_says_unverified(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fail closed: the method is `hnsw` and the fleet cannot be read, so no index is."""
    index_state._cache[(DOCUMENT_INDEX, ORG)] = (
        math.inf,
        index_state._State([], frozenset({"docs"}), WIDTH),
    )

    async def unreadable(*_: Any, **__: Any) -> Any:
        raise ConnectionError("no fleet")

    monkeypatch.setattr(index_state.instances, "read_below", unreadable)
    ch = _CH(scan=[_scanned("doc://a", 0.4)])

    _hits, report = await _search(_q(), ch)

    assert ch.kinds() == ["scan"] and report.vector_index_skipped() == [("docs", "unverified")]
    assert degradations.current() == [NOTE.format("unverified")]


async def test_the_search_state_is_read_once_and_kept(
    monkeypatch: pytest.MonkeyPatch, clock: ManualClock
) -> None:
    """The fleet is read once for the process and each org's state once, the beat
    before the states, with the first searches of a cache period; a later search reads
    neither. Once the period has passed the next search reads the fleet again, and each
    org's state with its own next search: no state outlasts the beat it was read
    beside."""
    orgs = (ORG, "another-org")
    for org in orgs:
        index_state._cache[(DOCUMENT_INDEX, org)] = (
            math.inf,
            index_state._State([], frozenset({"docs"}), WIDTH),
        )
    reads: list[str] = []

    async def below(_ch: Any, migration: int) -> tuple[int, bool]:
        reads.append(f"below {migration}")
        return 10**12, False

    async def states(spec: vi.IndexSpec, org: str) -> list[vi.IndexState]:
        # a `building` row or a reset another replica just took is in the read
        assert sequential_reads_var.get()
        reads.append(f"states {org}")
        return [_state(org=org)]

    async def searched(org: str) -> None:
        ch = _CH(candidates=[_candidate("doc://a", 0.1)])
        _hits, report = await _search(_q(org=org), ch)
        assert report.vector_methods() == ["hnsw"]

    monkeypatch.setattr(index_state.instances, "read_below", below)
    monkeypatch.setattr(index_state, "org_build_states", states)
    fleet = f"below {DOCUMENT_INDEX.migration}"
    for _ in range(2):
        for org in orgs:
            await searched(org)
    assert reads == [fleet, f"states {ORG}", "states another-org"]

    clock.advance(vi.STATE_CACHE_SECONDS - 1)
    await searched(ORG)
    assert len(reads) == 3
    clock.advance(1)
    await searched("another-org")
    await searched("another-org")
    assert reads[3:] == [fleet, "states another-org"]
    await searched(ORG)
    assert reads[5:] == [f"states {ORG}"]


# Every field of the query: a filter on the chunks, or named here as none.
_NOT_A_FILTER = {
    "org",
    "namespaces",
    "embedding_model",
    "query_vec",
    "top_k",
    "tags_every",  # narrows only a search that names `tags`
    "keys",
    "tokens",
    "idfs",
    "avgdl",
    "recent",
    "after",
    "list_all",  # a listing ordered by date: the lexical leg's scan, which reads no index
    "brute_force",
    "rows_after_fusion",  # when the lexical leg's rows are read; the vector leg reads its own
    "include_hidden",  # widens the scope past what an index holds: scanned, as a filter is
    "literals",  # the literal leg's terms: that leg is a scan of its own, the others read none
    "literal_leg",  # marks the literal leg's scan, which reads no vector index
}
_FILTERS: dict[str, Any] = {
    "tags": ["policy"],
    "exclude_tags": ["draft"],
    "since_seconds": 3600,
    "dated": DateRange(datetime(2020, 1, 1, tzinfo=UTC), None),
    "created": DateRange(datetime(2020, 1, 1, tzinfo=UTC), None),
    "source_homes": (("team", "source:wiki"),),
    "uri_prefixes": ["doc://a"],
    "session_ids": ["s-1"],
    "source_classes": ["asserted"],
    "formats": ["sql"],
    "block_types": ["paragraph"],
    "shared_only": True,
    "every_token": ["policy"],
    "docset": DocSetFilter(contains="policy excerpt"),
    "record_ns": record_bound_ns(datetime(2020, 1, 1, tzinfo=UTC)),
}


def test_every_field_of_the_query_is_a_filter_or_named_as_none() -> None:
    """A field added to the query is classified here before an index serves it: a
    filter the index read does not know would be applied after the graph."""
    fields = {f.name for f in dataclasses.fields(HybridSearchQuery)}
    assert fields == _NOT_A_FILTER | set(_FILTERS)
    assert not search.filtered(_q())
    for name, value in _FILTERS.items():
        assert search.filtered(_q(**{name: value})), name
    # The literal leg's own scan filters on its terms; it never reads an index.
    assert search.filtered(_q(literals=("X",), literal_leg=True))


@pytest.mark.parametrize(
    ("over", "reason"),
    [
        *(({name: value}, "filtered") for name, value in _FILTERS.items()),
        ({"brute_force": True}, "requested"),
        ({"include_hidden": True}, "filtered"),
        ({"top_k": 126}, "page_size"),
    ],
)
async def test_a_request_the_index_cannot_answer_is_scanned(
    clock: ManualClock, over: dict[str, Any], reason: str
) -> None:
    """A filter, a request for brute force, a read of hidden passages (which no index
    holds) and a page over 125 rows are answered by the scan, with the reason and no
    note: that is how the method works."""
    _hold(_state())
    ch = _CH(scan=[_scanned("doc://a", 0.4)])

    _hits, report = await _search(_q(**over), ch)

    assert ch.kinds() == ["scan"]
    assert report.vector_methods() == ["brute_force"]
    assert report.vector_index_skipped() == [("docs", reason)]
    assert degradations.current() == []


async def test_a_page_of_125_rows_asks_for_a_thousand_candidates(clock: ManualClock) -> None:
    _hold(_state())
    ch = _CH(candidates=[_candidate("doc://a", 0.1)])
    _hits, report = await _search(_q(top_k=125), ch)
    _sql, params, settings = ch.of("candidates")
    assert params["c"] == 1000 and settings is not None
    assert settings["hnsw_candidate_list_size_for_search"] == 1000
    assert report.vector_methods() == ["hnsw"]


async def test_a_small_page_asks_for_sixty_candidates(clock: ManualClock) -> None:
    _hold(_state())
    ch = _CH(candidates=[_candidate("doc://a", 0.1)])
    await _search(_q(top_k=3), ch)
    assert ch.of("candidates")[1]["c"] == 60


async def test_indexes_that_rescore_too_many_rows_are_scanned(clock: ManualClock) -> None:
    """The estimates of the request's indexes are summed against the bound; a row that
    holds no estimate counts as the bound."""
    half = vi.RESCORING_BOUND_ROWS // 2
    _hold(
        _state("docs", detail={"estimate": half}),
        _state("notes", detail={"estimate": half}),
        _state("wiki", detail={"estimate": None}),
    )
    scan = [_scanned("doc://a", 0.4), _scanned("doc://n", 0.5, "notes")]

    ch = _CH(scan=scan)
    _hits, report = await _search(_q(namespaces=("docs", "notes")), ch)
    assert ch.kinds() == ["scan"]
    assert report.vector_index_skipped() == [("docs", "merging"), ("notes", "merging")]
    assert degradations.current() == []

    ch = _CH(scan=scan)
    _hits, report = await _search(_q(namespaces=("wiki",)), ch)
    assert ch.kinds() == ["scan"] and report.vector_index_skipped() == [("wiki", "merging")]

    ch = _CH(candidates=[_candidate("doc://a", 0.1)])
    _hits, report = await _search(_q(namespaces=("docs",)), ch)
    assert ch.kinds() == ["candidates", "keyed"] and report.vector_index_skipped() == []


@pytest.mark.parametrize(
    ("top_k", "estimate", "read"),
    [
        (20, 39_999, True),  # 160 candidates: the estimate as the build recorded it
        (45, 17_777, True),  # 360 candidates: 2.25 times the estimate, under the bound
        (45, 17_778, False),
        (125, 6_399, True),  # 1,000 candidates: 6.25 times the estimate
        (125, 6_400, False),
    ],
)
async def test_the_rescoring_bound_is_checked_for_the_reads_own_candidates(
    clock: ManualClock, top_k: int, estimate: int, read: bool
) -> None:
    """The build records the rows a read of 160 candidates rescores, and ClickHouse
    rescores a granule for each candidate: a read that asks for more candidates counts
    the estimate that many times over before it is held against the bound."""
    assert vi.candidate_count(20) == vi.CANDIDATE_COUNT
    _hold(_state(detail={"estimate": estimate}))
    ch = _CH(candidates=[_candidate("doc://a", 0.1)], scan=[_scanned("doc://a", 0.1)])

    _hits, report = await _search(_q(top_k=top_k), ch)

    assert ch.kinds() == (["candidates", "keyed"] if read else ["scan"])
    assert report.vector_index_skipped() == ([] if read else [("docs", "merging")])
    assert degradations.current() == []


async def test_a_flagged_candidate_is_not_sent_to_the_keyed_read(clock: ManualClock) -> None:
    """A retired version and a key's second row are dropped before the keyed read."""
    _hold(_state())
    near = [
        _candidate("doc://old", 0.05, retired=1),
        _candidate("doc://a", 0.1),
        _candidate("doc://a", 0.1),
        _candidate("doc://b", 0.2),
    ]
    ch = _CH(candidates=near)

    hits, _report = await _search(_q(), ch)

    assert ch.of("keyed")[1]["keys"] == [("docs", "doc://a", 0, 1), ("docs", "doc://b", 0, 1)]
    assert [h.source_uri for h in hits] == ["doc://a", "doc://b"]


async def test_spare_keys_absorb_a_deleted_chunk(clock: ManualClock) -> None:
    """The keyed read takes ten keys beyond the page, so an index row whose chunk is
    gone costs one of them and the page is still the nearest live rows."""
    _hold(_state())
    near = [_candidate(f"doc://{n:02d}", n / 100) for n in range(60)]
    live = [("docs", f"doc://{n:02d}", 0, 1) for n in range(60) if n != 1]
    ch = _CH(candidates=near, live=live)

    hits, report = await _search(_q(top_k=3), ch)

    assert ch.kinds() == ["candidates", "keyed"]
    assert len(ch.of("keyed")[1]["keys"]) == 3 + docs.CANDIDATE_SPARE_KEYS
    assert [h.source_uri for h in hits] == ["doc://00", "doc://02", "doc://03"]
    assert report.vector_methods() == ["hnsw"] and report.vector_index_skipped() == []


async def test_a_short_page_runs_the_scan_and_says_failed(clock: ManualClock) -> None:
    """The index returned as many candidates as asked for and fewer live rows than the
    page among the keys read: nearer live chunks may lie beyond them, so the scan
    answers."""
    _hold(_state())
    near = [_candidate(f"doc://{n:02d}", n / 100) for n in range(60)]
    ch = _CH(
        candidates=near,
        live=[("docs", "doc://00", 0, 1), ("docs", "doc://59", 0, 1)],
        scan=[_scanned("doc://00", 0.0), _scanned("doc://59", 0.59), _scanned("doc://x", 0.6)],
    )

    hits, report = await _search(_q(top_k=3), ch)

    assert ch.kinds() == ["candidates", "keyed", "scan"]
    assert ch.of("scan")[1]["nss"] == ["docs"]
    assert [h.source_uri for h in hits] == ["doc://00", "doc://59", "doc://x"]
    assert report.vector_methods() == ["brute_force"]
    assert report.vector_index_skipped() == [("docs", "failed")]
    assert degradations.current() == [NOTE.format("failed")]


async def test_a_page_the_whole_index_cannot_fill_is_whole(clock: ManualClock) -> None:
    """Fewer candidates than asked for are the whole index when they are as many rows
    as its build counted: with every unflagged key read, a page shorter than the limit
    is the namespace's and no scan runs."""
    _hold(_state(detail={"rows": 2}))
    near = [_candidate("doc://a", 0.1), _candidate("doc://gone", 0.2)]
    ch = _CH(candidates=near, live=[("docs", "doc://a", 0, 1)])

    hits, report = await _search(_q(), ch)

    assert ch.kinds() == ["candidates", "keyed"]
    assert [h.source_uri for h in hits] == ["doc://a"] and report.vector_methods() == ["hnsw"]


@pytest.mark.parametrize("returned", [0, 59])
async def test_an_index_that_lost_rows_runs_the_scan_and_says_failed(
    clock: ManualClock, returned: int
) -> None:
    """The index table loses rows only by a partition drop. A read that returns fewer
    candidates than it asked for, and fewer than the build counted when it vouched
    for the index, is of a partition that was dropped since, empty or being filled
    again: its rows are not the namespace's nearest, so the scan answers and no keyed
    read runs. Across namespaces the counts add up."""
    _hold(_state(detail={"rows": 5_000}), _state("notes", detail={"rows": 30}))
    near = [_candidate(f"doc://{n:02d}", n / 100) for n in range(returned)]
    scan = [_scanned("doc://00", 0.0), _scanned("doc://x", 0.6)]

    ch = _CH(candidates=near, scan=scan)
    hits, report = await _search(_q(top_k=3), ch)

    assert ch.kinds() == ["candidates", "scan"]
    assert [h.source_uri for h in hits] == ["doc://00", "doc://x"]
    assert report.vector_methods() == ["brute_force"]
    assert report.vector_index_skipped() == [("docs", "failed")]
    assert degradations.current() == [NOTE.format("failed")]

    # both namespaces of a request: fewer rows than the two builds counted together,
    # and with 59 returned more than either build counted alone
    vector_index_read.reset_skips()
    _hold(_state(detail={"rows": 40}), _state("notes", detail={"rows": 30}))
    ch = _CH(candidates=[_candidate("doc://n", 0.1, namespace="notes")] * 30 + near[:29], scan=scan)
    _hits, report = await _search(_q(top_k=3, namespaces=("docs", "notes")), ch)
    assert ch.kinds() == ["candidates", "scan"]
    assert report.vector_index_skipped() == [("docs", "failed"), ("notes", "failed")]


async def test_a_time_limit_runs_the_scan_and_skips_the_index_for_30_s(
    clock: ManualClock,
) -> None:
    """A candidate statement that passes its limit is answered by the scan; the process
    then leaves the namespace's index alone for 30 s and reads it again after."""
    _hold(_state())
    slow = _CH(candidate_error=TimeoutError("1 s"), scan=[_scanned("doc://a", 0.4)])

    hits, report = await _search(_q(), slow)

    assert slow.kinds() == ["candidates", "scan"] and [h.source_uri for h in hits] == ["doc://a"]
    assert report.vector_index_skipped() == [("docs", "failed")]
    assert degradations.current() == [NOTE.format("failed")]

    clock.advance(vi.INDEX_SKIP_SECONDS - 1)
    _hold(_state())
    ch = _CH(candidates=[_candidate("doc://a", 0.1)], scan=[_scanned("doc://a", 0.4)])
    _hits, report = await _search(_q(), ch)
    assert ch.kinds() == ["scan"] and report.vector_index_skipped() == [("docs", "failed")]

    clock.advance(1)
    _hold(_state())
    _hits, report = await _search(_q(), ch)
    assert ch.kinds() == ["scan", "candidates", "keyed"]
    assert report.vector_methods() == ["hnsw"] and report.vector_index_skipped() == []


async def test_a_failed_keyed_read_runs_the_scan(clock: ManualClock) -> None:
    _hold(_state())

    class _Broken(_CH):
        async def query_all(self, sql: str, params: Any = None, *, settings: Any = None) -> Any:
            if "IN {keys:" in sql:
                self.calls.append(("keyed", sql, params, settings))
                raise ConnectionError("gone")
            return await super().query_all(sql, params, settings=settings)

    ch = _Broken(candidates=[_candidate("doc://a", 0.1)], scan=[_scanned("doc://a", 0.1)])
    hits, report = await _search(_q(), ch)
    assert ch.kinds() == ["candidates", "keyed", "scan"] and len(hits) == 1
    assert report.vector_index_skipped() == [("docs", "failed")]


async def test_indexed_and_unindexed_namespaces_merge_by_distance(clock: ManualClock) -> None:
    """The indexed namespace is read through its index and the other by the scan of
    that namespace alone; the page is the nearest of both, and the answer names both
    methods."""
    _hold(_state("docs"))
    ch = _CH(
        candidates=[_candidate("doc://a", 0.1), _candidate("doc://c", 0.3)],
        scan=[_scanned("doc://b", 0.2, "notes"), _scanned("doc://d", 0.4, "notes")],
    )

    hits, report = await _search(_q(namespaces=("docs", "notes"), top_k=3), ch)

    assert sorted(ch.kinds()) == ["candidates", "keyed", "scan"]
    assert ch.of("scan")[1]["nss"] == ["notes"] and ch.of("candidates")[1]["idx"] == ["docs"]
    assert [(h.namespace, h.source_uri) for h in hits] == [
        ("docs", "doc://a"),
        ("notes", "doc://b"),
        ("docs", "doc://c"),
    ]
    assert report.vector_methods() == ["brute_force", "hnsw"]
    assert report.vector_index_skipped() == []


async def test_a_deeper_fetch_of_a_namespace_replaces_what_the_first_recorded(
    clock: ManualClock,
) -> None:
    """A search that fetches a deeper page serves that page alone, so the answer names
    what ranked it: a first page read through the index and a deeper one the scan
    ranked is `brute_force` with the reason, and the reverse is `hnsw` with none."""
    _hold(_state())
    ch = _CH(candidates=[_candidate("doc://a", 0.1)], scan=[_scanned("doc://a", 0.1)])

    with vector_index_read.reporting() as report:
        await hybrid_search(_q(top_k=100), ch=ch)  # type: ignore[arg-type]
        assert report.vector_methods() == ["hnsw"]
        await hybrid_search(_q(top_k=200), ch=ch)  # type: ignore[arg-type]
    assert report.vector_methods() == ["brute_force"]
    assert report.vector_index_skipped() == [("docs", "page_size")]

    with vector_index_read.reporting() as report:
        await hybrid_search(_q(top_k=200), ch=ch)  # type: ignore[arg-type]
        await hybrid_search(_q(top_k=100), ch=ch)  # type: ignore[arg-type]
    assert report.vector_methods() == ["hnsw"]
    assert report.vector_index_skipped() == []


async def test_the_fallback_note_stays_out_of_provider_health(clock: ManualClock) -> None:
    """One namespace's index does not mark the deployment: the note is in `degraded`
    and no provider's failures count it."""
    _hold(_state(build_age_ms=700_000))
    # The state is the process's: a record another test left would age between two
    # reads, so the search starts from none.
    provider_health.reset()

    await _search(_q(), _CH(scan=[_scanned("doc://a", 0.4)]))

    assert degradations.current() == [NOTE.format("unverified")]
    assert provider_health.status() == {"degraded": False, "providers": {}}


def test_the_answer_carries_the_methods_and_the_skipped_namespaces(
    monkeypatch: pytest.MonkeyPatch, clock: ManualClock
) -> None:
    """`knowledge.search` copies the request's report to its answer, sends
    `brute_force` to the leg, and answers an empty method list in lexical mode."""
    import asyncio
    from types import SimpleNamespace

    from server.knowledge.api.models_knowledge import KnowledgeSearchInput
    from server.knowledge.app import knowledge_search as handler

    async def embed(_text: str) -> list[float]:
        return [0.5] * WIDTH

    monkeypatch.setattr(
        handler, "get_embedder", lambda: SimpleNamespace(model_name=MODEL, embed=embed)
    )
    ch = _CH(candidates=[_candidate("doc://a", 0.1)], scan=[_scanned("doc://a", 0.1)])
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)

    async def no_documents(*_: Any, **__: Any) -> dict[Any, Any]:
        return {}

    async def no_marks(*_: Any, **__: Any) -> Any:
        return handler.hit_marks.ServedPage({}, {})

    monkeypatch.setattr(handler.hit_documents, "fill", no_documents)
    monkeypatch.setattr(handler.hit_marks, "read", no_marks)
    _hold(_state())
    asked = KnowledgeSearchInput(
        org=ORG, namespace="docs", query="deploys", namespace_scope="this", search_mode="semantic"
    )

    out = asyncio.run(handler.handle_knowledge_search(asked))
    assert out.vector_methods == ["hnsw"] and out.vector_index_skipped == []
    assert [hit.source_uri for hit in out.results] == ["doc://a"]

    out = asyncio.run(
        handler.handle_knowledge_search(asked.model_copy(update={"brute_force": True}))
    )
    assert out.vector_methods == ["brute_force"]
    assert [(s.namespace, s.reason) for s in out.vector_index_skipped] == [("docs", "requested")]
    assert out.model_dump()["vector_index_skipped"] == [
        {"namespace": "docs", "reason": "requested"}
    ]

    out = asyncio.run(
        handler.handle_knowledge_search(asked.model_copy(update={"search_mode": "lexical"}))
    )
    assert out.vector_methods == [] and out.vector_index_skipped == []


def test_the_reference_names_every_reason_and_method() -> None:
    """The reasons and methods an answer can carry are the ones its fields describe."""
    page = (
        Path(__file__).resolve().parents[2] / "docs/reference/operations/knowledge.md"
    ).read_text()
    for word in (*vi.SKIP_REASONS, vi.BRUTE_FORCE, vi.HNSW):
        assert f"`{word}`" in page, word
    assert vi.NOTED_SKIPS < set(vi.SKIP_REASONS)


# --- the two statements, on clickhouse-local ---

needs_clickhouse = pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")


class _Local:
    """The tables kept under `path`, each statement a clickhouse-local run."""

    def __init__(self, path: Path) -> None:
        self.path = path
        tables = ("chunks", "chunk_supersessions", "chunk_vectors")
        run(["SET enable_quantized_codec = 1", *(ddl(t) for t in tables)], "SELECT 1", path=path)

    async def query_all(self, sql: str, params: Any = None, *, settings: Any = None) -> Any:
        return run(["USE loom"], sql, params, path=self.path)


_VECTOR = "arrayMap(i -> toFloat32(cityHash64(number, i) % 2000) / 1000 - 1, range(3072))"
_CHUNKS = (
    "INSERT INTO loom.chunks (org, namespace, source_uri, chunk_idx, content, embedding_model, "
    "embedding_dim, embedding, doc_version, agent, user_id, session_id) "
    f"SELECT 'o', 'docs', concat('doc://', toString(number)), 0, 'text', 'm', 3072, {_VECTOR}, "
    "1, 'a1', 'u1', 's1' FROM numbers(12)"
)
_INDEX_ROWS = (
    "INSERT INTO loom.chunk_vectors (org, namespace, embedding_model, source_uri, chunk_idx, "
    "doc_version, agent, user_id, session_id, embedding) "
    "SELECT org, namespace, embedding_model, source_uri, chunk_idx, doc_version, agent, user_id, "
    "session_id, embedding FROM loom.chunks SETTINGS materialize_skip_indexes_on_insert = 0"
)
_RETIRE = (
    "INSERT INTO loom.chunk_supersessions (org, namespace, embedding_model, source_uri, "
    "doc_version, superseded_at) SELECT 'o', 'docs', 'm', 'doc://3', 1, now()"
)


@needs_clickhouse
async def test_the_same_key_has_the_same_distance_from_both_tables(tmp_path: Path) -> None:
    """The index table stores each chunk's vector as `loom.chunks` does, so the read
    through the index and the scan give one page: the same keys, in the same order, at
    the same distances, without the retired version."""
    ch = _Local(tmp_path)
    for statement in (_CHUNKS, _INDEX_ROWS, _RETIRE):
        await ch.query_all(statement)
    asked = _q(org="o", query_vec=[math.sin(i) for i in range(3072)], top_k=5, embedding_model="m")

    through = await vector_index_read.page(asked, ("docs",), ch)  # type: ignore[arg-type]
    scanned = await hybrid_search(asked, ch=ch)  # type: ignore[arg-type]

    assert through is not None and len(scanned) == 5
    assert [h.source_uri for h in through] == [h.source_uri for h in scanned]
    assert "doc://3" not in {h.source_uri for h in through}
    for index_hit, scan_hit in zip(through, scanned, strict=True):
        assert index_hit.distance == pytest.approx(scan_hit.distance, abs=1e-6)
        assert dataclasses.replace(index_hit, distance=0.0, score=0.0) == dataclasses.replace(
            scan_hit, distance=0.0, score=0.0
        )


@needs_clickhouse
def test_the_org_state_read_is_one_row_a_namespace_of_that_org(tmp_path: Path) -> None:
    """The search's state read returns the org's namespaces only, each with its newest
    rows and their ages by ClickHouse's clock."""
    run([ddl("chunk_vector_state")], "SELECT 1", path=tmp_path)
    insert = (
        "INSERT INTO loom.chunk_vector_state (org, namespace, slot, value, detail, actor, "
        "written_at) SELECT {org:String}, 'docs', {slot:String}, {value:String}, "
        "{detail:String}, 't', now64(3) - toIntervalSecond({ago:UInt32})"
    )
    detail = json.dumps({"reset": 0, "model": "m", "width": 8})
    for org, slot, value, held, ago in (
        ("o", "method", "hnsw", "", 90),
        ("o", "build", "ready", detail, 30),
        ("other", "method", "hnsw", "", 0),
    ):
        row = {"org": org, "slot": slot, "value": value, "detail": held, "ago": ago}
        run(["USE loom"], insert, row, path=tmp_path)
    rows = run(["USE loom"], S.org_build_states, {"org": "o"}, path=tmp_path)
    (state,) = [vi.index_state(row) for row in rows]
    assert (state.org, state.namespace, state.method, state.build) == ("o", "docs", "hnsw", "ready")
    assert 30_000 <= state.build_age_ms < 90_000
    assert not state.refusal(model="m", width=8, below_age_ms=10**12)
    assert state.refusal(model="m", width=8, below_age_ms=state.build_age_ms) == "unverified"


async def test_the_keyed_read_leaves_out_a_withheld_sources_copies(
    clock: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the read through an index serves a copy the scan would withhold: the
    keyed read on `loom.chunks` carries the term and its values, also for a source that
    passed the bound after the plan was made."""
    from server.knowledge.app import copy_freshness

    source = "11111111-1111-4111-8111-111111111111"
    held = copy_freshness.Withheld(pairs=frozenset({("docs", source)}))
    # What the plan is answered, then what the keyed read is.
    answers = [copy_freshness.Withheld(), held]

    async def withheld(org: str, namespaces: Any, *, ch: Any = None) -> copy_freshness.Withheld:
        assert (org, tuple(namespaces)) == (ORG, ("docs",))
        return answers.pop(0)

    monkeypatch.setattr(copy_freshness, "withheld", withheld)
    _hold(_state())
    near = [_candidate(f"source-doc:{source}:page", 0.1), _candidate("doc://b", 0.2)]
    ch = _CH(candidates=near, live=[("docs", "doc://b", 0, 1)])

    hits, report = await _search(_q(), ch)

    assert [h.source_uri for h in hits] == ["doc://b"] and not answers
    assert report.vector_methods() == ["hnsw"]
    sql, params, _settings = ch.of("keyed")
    assert "NOT (startsWith(source_uri, {wh_prefix:String}) AND (" in sql
    assert params["wh_pairs"] == [("docs", source)] and params["wh_prefix"] == "source-doc:"


@pytest.mark.parametrize(
    "held",
    [
        {"pairs": frozenset({("docs", "11111111-1111-4111-8111-111111111111")})},
        {"unread": frozenset({"docs"})},
    ],
)
async def test_a_namespace_with_a_withheld_source_is_scanned_as_a_filtered_request_is(
    clock: ManualClock, monkeypatch: pytest.MonkeyPatch, held: dict[str, Any]
) -> None:
    """Fails when a namespace that holds a withheld source, or whose stamps could not be
    read, is read through its index: the term would cut the graph's page short, so the
    scan ranks it under the term, the reason is `filtered`, no read of the index is
    counted as failed, and a namespace beside it with nothing withheld keeps its index."""
    from server.knowledge.app import copy_freshness

    left_out = copy_freshness.Withheld(**held)

    async def withheld(org: str, namespaces: Any, *, ch: Any = None) -> copy_freshness.Withheld:
        return left_out

    monkeypatch.setattr(copy_freshness, "withheld", withheld)
    _hold(_state(), _state("wiki"))
    near = [_candidate("doc://w", 0.3, namespace="wiki")]
    ch = _CH(candidates=near, scan=[_scanned("doc://b", 0.2)])

    hits, report = await _search(_q(namespaces=("docs", "wiki")), ch)

    assert [(h.namespace, h.source_uri) for h in hits] == [("docs", "doc://b"), ("wiki", "doc://w")]
    assert report.vector_index_skipped() == [("docs", vi.SKIP_FILTERED)]
    assert report.ranked == {"docs": vi.BRUTE_FORCE, "wiki": vi.HNSW}
    assert ch.of("candidates")[1]["idx"] == ["wiki"]
    sql, params, _settings = ch.of("scan")
    assert "NOT (startsWith(source_uri, {wh_prefix:String}) AND (" in sql
    assert params["nss"] == ["docs"]
    assert degradations.current() == [] and len(vector_index_read._skips) == 0
