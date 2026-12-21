"""Bounded search cost per tenant: an org's memory searches scanning vectors are capped per
process at its share of LOOM_MEMORY_SEARCH_ORG_VECTOR_SLOTS (429 past it, before a vector
leg runs), a write into a namespace whose vectors pass LOOM_NAMESPACE_SCAN_CEILING_ROWS
says so on `degraded` without waiting for the count, and a search that reads a whole
namespace past LOOM_SEARCH_SCOPE_CEILING_ROWS answers 422 SCOPE_TOO_LARGE."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

from server.core import ch as ch_mod
from server.core import tenant_slots
from server.core.errors import RateLimitedError
from server.memory.api.models_search import MemorySearchInput
from server.memory.app import scan_ceiling
from server.observability import degradations
from server.settings import settings
from tests.unit._search_plan import NO_DEADLINE, search_plan, turns_found
from tests.unit.clickhouse_local import CLICKHOUSE, EMBEDDINGS, run
from tests.unit.clock_fake import ManualClock
from tests.unit.memory_search_fakes import install_search_fakes


@pytest.fixture(autouse=True)
def _one_process(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "memory_search_org_vector_slots", 2)
    monkeypatch.setattr(settings, "replica_count", 1)
    monkeypatch.setattr(settings, "web_workers", 1)


# ---------------------------------------------------------------------------
# The per-org vector-scan slots.
# ---------------------------------------------------------------------------


def test_the_cap_is_the_deployments_divided_by_its_processes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "memory_search_org_vector_slots", 32)
    monkeypatch.setattr(settings, "replica_count", 4)
    monkeypatch.setattr(settings, "web_workers", 2)
    assert tenant_slots.vector_scan_cap() == 4
    monkeypatch.setattr(settings, "replica_count", 64)  # never below one
    assert tenant_slots.vector_scan_cap() == 1
    monkeypatch.setattr(settings, "memory_search_org_vector_slots", 0)  # no cap
    assert tenant_slots.vector_scan_cap() == 0


async def _until_set(*events: asyncio.Event) -> None:
    """Wait for `events`, failing in 5 s rather than hanging when the task that should set
    one raised first."""
    async with asyncio.timeout(5):
        await asyncio.gather(*(e.wait() for e in events))


async def _request(org: str, entered: asyncio.Event, release: asyncio.Event) -> None:
    """One request (`hold` binds its scan count) running one scan until `release`."""
    with tenant_slots.hold(org), tenant_slots.vector_scan(org):
        entered.set()
        await release.wait()


async def test_admits_the_share_and_refuses_one_more_with_429() -> None:
    release = asyncio.Event()
    entered = [asyncio.Event(), asyncio.Event()]
    holders = [asyncio.create_task(_request("acme", e, release)) for e in entered]
    await _until_set(*entered)
    with tenant_slots.hold("acme"):
        with pytest.raises(RateLimitedError) as caught:
            with tenant_slots.vector_scan("acme"):
                pass
    assert caught.value.status_code == 429 and caught.value.code == "RATE_LIMITED"
    assert caught.value.extra["retry_after_s"] == 1
    with tenant_slots.hold("other"), tenant_slots.vector_scan("other"):  # its own share
        assert tenant_slots._VECTOR_SCANS == {"acme": 2, "other": 1}
    release.set()
    await asyncio.gather(*holders)
    assert tenant_slots._VECTOR_SCANS == {}


async def test_a_requests_concurrent_scans_share_one_slot() -> None:
    """A search's namespaces, its sub-queries, and sibling searches one request starts as
    tasks before any scan runs (loom_search's repository decisions, context.pack's sections)
    run on one slot."""
    gate = asyncio.Event()
    seen: list[int] = []
    entered = [asyncio.Event() for _ in range(3)]

    async def search(started: asyncio.Event) -> None:
        with tenant_slots.vector_scan("acme"):
            seen.append(tenant_slots._VECTOR_SCANS["acme"])
            started.set()
            await gate.wait()

    with tenant_slots.hold("acme"):
        siblings = [asyncio.create_task(search(e)) for e in entered]
        await _until_set(*entered)
        assert seen == [1, 1, 1] and tenant_slots._VECTOR_SCANS == {"acme": 1}
        gate.set()
        await asyncio.gather(*siblings)
        # between scans the request holds none
        assert tenant_slots._VECTOR_SCANS == {}
        with tenant_slots.vector_scan("acme"):  # a later scan takes it again
            assert tenant_slots._VECTOR_SCANS == {"acme": 1}
    assert tenant_slots._VECTOR_SCANS == {}


async def test_only_a_requests_first_scan_is_refused() -> None:
    """A search refused halfway would throw away the scans it ran: once admitted, a
    request's later scan takes the slot again over the cap."""
    release = asyncio.Event()
    entered = [asyncio.Event(), asyncio.Event()]
    with tenant_slots.hold("acme"):
        with tenant_slots.vector_scan("acme"):
            pass  # the request's first scan ran and gave the slot back
        holders = [asyncio.create_task(_request("acme", e, release)) for e in entered]
        await _until_set(*entered)
        with tenant_slots.vector_scan("acme"):
            assert tenant_slots._VECTOR_SCANS == {"acme": 3}
            # another request (outside this one) is refused at its first scan
            with tenant_slots.uncounted(), tenant_slots.hold("acme"):
                with pytest.raises(RateLimitedError), tenant_slots.vector_scan("acme"):
                    pass
    release.set()
    await asyncio.gather(*holders)
    assert tenant_slots._VECTOR_SCANS == {}


async def test_a_wide_search_keeps_its_place_between_read_windows() -> None:
    """`each` reads namespaces four at a time, and the request holds no slot between two
    windows: another request that takes the last slot there does not refuse the second
    window."""
    from server.core.vectors.private_first import each

    release = asyncio.Event()
    entered = [asyncio.Event(), asyncio.Event()]
    scanned: list[str] = []
    holder: list[asyncio.Task[None]] = []

    async def scan(ns: str) -> str:
        with tenant_slots.vector_scan("acme"):
            scanned.append(ns)
        if ns == "ns3":  # the first window's last read: fill the share before the next
            holder.extend(asyncio.create_task(_request("acme", e, release)) for e in entered)
            await _until_set(*entered)
            assert tenant_slots._VECTOR_SCANS == {"acme": 2}
        return ns

    with tenant_slots.hold("acme"):
        got = await each(scan)([f"ns{i}" for i in range(8)])
    assert got == scanned == [f"ns{i}" for i in range(8)]
    release.set()
    await asyncio.gather(*holder)
    assert tenant_slots._VECTOR_SCANS == {}


def test_no_scan_is_capped_at_zero(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "memory_search_org_vector_slots", 0)
    tenant_slots._VECTOR_SCANS["acme"] = 5  # scans running: none refuses a first search
    with tenant_slots.hold("acme"):
        tenant_slots.check_vector_scan("acme")
        tenant_slots.admit_vector_scans("acme")
    tenant_slots._VECTOR_SCANS.clear()
    for _ in range(3):
        with tenant_slots.hold("acme"), tenant_slots.vector_scan("acme"):
            with tenant_slots.hold("acme"), tenant_slots.vector_scan("acme"):
                # counted, never refused: a cap raised mid-scan sees the scans running
                assert tenant_slots._VECTOR_SCANS == {"acme": 2}
                tenant_slots.check_vector_scan("acme")
    assert tenant_slots._VECTOR_SCANS == {}


async def _nested_request_ended_elsewhere() -> None:
    """Start a nested request (an assistant's tool call) here and end it in a task's copy of
    the context, as a streamed answer ends: this context still sees its counter."""
    inner = tenant_slots.hold("acme")
    inner.__enter__()

    async def end_elsewhere() -> None:
        inner.__exit__(None, None, None)

    await asyncio.create_task(end_elsewhere())


async def test_hold_gives_the_outer_request_its_scans_back() -> None:
    """A nested request (an assistant's tool call) counts its own scans, and the outer one's
    are back when it ends, in this context or another."""
    with tenant_slots.hold("acme"):
        outer = tenant_slots._REQUEST_SCANS.get()
        with tenant_slots.hold("acme"):
            assert tenant_slots._REQUEST_SCANS.get() is not outer
        assert tenant_slots._REQUEST_SCANS.get() is outer
        # no error (a token reset would raise there)
        await _nested_request_ended_elsewhere()
    assert tenant_slots._REQUEST_SCANS.get() is None


def test_a_nested_request_shares_its_outer_requests_admission() -> None:
    """An assistant's tool call runs as a request inside the answer's: once the answer was
    admitted, a tool call's first scan is not refused over a share other requests filled."""
    with tenant_slots.hold("o"):
        with tenant_slots.vector_scan("o"):
            pass
        tenant_slots._VECTOR_SCANS["o"] = 2  # other requests' scans fill the share
        with tenant_slots.hold("o"):
            tenant_slots.check_vector_scan("o")
            with tenant_slots.vector_scan("o"):
                assert tenant_slots._VECTOR_SCANS["o"] == 3
        assert tenant_slots._VECTOR_SCANS == {"o": 2}
    # a nested request whose outer one was never admitted is refused, as a first scan is
    with tenant_slots.hold("o"), tenant_slots.hold("o"):
        with pytest.raises(RateLimitedError):
            with tenant_slots.vector_scan("o"):
                pass


def test_admitting_a_requests_scans_up_front_refuses_or_admits_without_a_slot() -> None:
    """An assistant answer admits its scans when it opens: refused there on a full share, or
    admitted, so its tool calls' scans then pass a share other requests filled."""
    tenant_slots._VECTOR_SCANS["o"] = 2
    with tenant_slots.hold("o"), pytest.raises(RateLimitedError):
        tenant_slots.admit_vector_scans("o")
    tenant_slots._VECTOR_SCANS.clear()
    with tenant_slots.hold("o"):
        tenant_slots.admit_vector_scans("o")
        assert tenant_slots._VECTOR_SCANS == {}  # no slot taken
        tenant_slots._VECTOR_SCANS["o"] = 2
        with tenant_slots.hold("o"), tenant_slots.vector_scan("o"):
            assert tenant_slots._VECTOR_SCANS["o"] == 3
    # a scan naming no org is not counted
    with tenant_slots.hold("acme"), tenant_slots.vector_scan(""):
        assert "" not in tenant_slots._VECTOR_SCANS
    # outside a request it admits nothing and refuses nothing
    tenant_slots.admit_vector_scans("o")


def test_an_org_a_nested_request_admitted_stays_admitted_for_the_outer_one() -> None:
    """The admission is one for the chain: an org a tool call admitted (through `code.ask`,
    say) is not refused at the answer's or a later tool call's scan of it."""
    with tenant_slots.hold("acme"):
        with tenant_slots.hold("acme"), tenant_slots.vector_scan("beta"):
            pass
        tenant_slots._VECTOR_SCANS["beta"] = 2  # other requests fill beta's share
        tenant_slots.check_vector_scan("beta")
        with tenant_slots.hold("acme"), tenant_slots.vector_scan("beta"):
            assert tenant_slots._VECTOR_SCANS["beta"] == 3


def test_the_up_front_check_is_per_org() -> None:
    """A request admitted for one org is still checked at another's full share."""
    with tenant_slots.hold("acme"):
        with tenant_slots.vector_scan("acme"):
            pass
        tenant_slots._VECTOR_SCANS["beta"] = 2
        tenant_slots.check_vector_scan("acme")
        with pytest.raises(RateLimitedError):
            tenant_slots.check_vector_scan("beta")


async def test_memory_ask_is_refused_before_its_knowledge_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`memory.ask` embeds the question for its knowledge read before its memory search: at
    a full share it is refused before that spend."""
    from server.memory.api.models_ask import MemoryAskInput
    from server.memory.app.ask import handler, source_context

    async def spent(*args: Any, **kwargs: Any) -> Any:
        pytest.fail("the knowledge read ran")

    monkeypatch.setattr(source_context, "prepare_knowledge", spent)
    tenant_slots._VECTOR_SCANS["o"] = 2
    inp = MemoryAskInput(org="o", namespace="n", agent="a", query="what is the path")
    with tenant_slots.hold("o"), pytest.raises(RateLimitedError):
        await handler.handle_memory_ask(inp)


async def test_a_corpus_shaped_ask_that_may_not_synthesize_is_refused_up_front(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without synthesis no document answer can serve the ask, so the shape alone does not
    skip the check."""
    from server.memory.api.models_ask import MemoryAskInput
    from server.memory.app.ask import handler, source_context

    async def spent(*args: Any, **kwargs: Any) -> Any:
        pytest.fail("the knowledge read ran")

    monkeypatch.setattr(source_context, "prepare_knowledge", spent)
    monkeypatch.setattr("server.memory.domain.ask_routing.is_corpus_task", lambda q: True)
    tenant_slots._VECTOR_SCANS["o"] = 2
    inp = MemoryAskInput(
        org="o", namespace="n", agent="a", query="summarize the documents", allow_synthesis=False
    )
    with tenant_slots.hold("o"), pytest.raises(RateLimitedError):
        await handler.handle_memory_ask(inp)


async def test_a_nested_request_ended_elsewhere_scans_on_the_admitted_outer_one() -> None:
    """The outer request was admitted, so the scans after a nested request that ended in
    another context run over a full share, as the outer request's do."""
    with tenant_slots.hold("acme"):
        with tenant_slots.vector_scan("acme"):  # the outer request is admitted
            assert tenant_slots._VECTOR_SCANS == {"acme": 1}
        await _nested_request_ended_elsewhere()
        tenant_slots._VECTOR_SCANS["acme"] = 2  # the org's share is in use
        tenant_slots.check_vector_scan("acme")
        with tenant_slots.vector_scan("acme"):
            assert tenant_slots._VECTOR_SCANS == {"acme": 3}


async def test_a_request_started_where_an_ended_one_is_bound_gets_no_admission_of_it() -> None:
    """A task the request started and did not join starts a request of its own after the
    first ended: the ended request's admission is not shared with it."""
    first_ended = asyncio.Event()

    async def later_request() -> None:
        await _until_set(first_ended)
        with tenant_slots.hold("acme"):
            tenant_slots._VECTOR_SCANS["acme"] = 2  # the org's share is in use
            with pytest.raises(RateLimitedError):
                tenant_slots.check_vector_scan("acme")

    with tenant_slots.hold("acme"):
        with tenant_slots.vector_scan("acme"):  # the first request is admitted
            pass
        task = asyncio.create_task(later_request())
    first_ended.set()
    await task


def test_a_requests_scan_of_another_org_takes_that_orgs_slot() -> None:
    with tenant_slots.hold("acme"), tenant_slots.vector_scan("acme"):
        tenant_slots._VECTOR_SCANS["beta"] = 2  # beta's share is in use
        with pytest.raises(RateLimitedError), tenant_slots.vector_scan("beta"):
            pass
        assert tenant_slots._VECTOR_SCANS == {"acme": 1, "beta": 2}


def test_a_cap_change_mid_request_keeps_the_slot_until_its_last_scan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with tenant_slots.hold("acme"):
        first = tenant_slots.vector_scan("acme")
        first.__enter__()
        monkeypatch.setattr(settings, "memory_search_org_vector_slots", 0)
        with tenant_slots.vector_scan("acme"):
            monkeypatch.setattr(settings, "memory_search_org_vector_slots", 2)
            first.__exit__(None, None, None)
            assert tenant_slots._VECTOR_SCANS == {"acme": 1}  # the second still scans
        assert tenant_slots._VECTOR_SCANS == {}
        # lowered to 0 while the slot is held: the last scan to end still gives it back
        with tenant_slots.vector_scan("acme"):
            monkeypatch.setattr(settings, "memory_search_org_vector_slots", 0)
        assert tenant_slots._VECTOR_SCANS == {}


def test_a_cap_raised_mid_request_does_not_refuse_its_next_scan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "memory_search_org_vector_slots", 0)
    with tenant_slots.hold("acme"):
        with tenant_slots.vector_scan("acme"):
            pass
        monkeypatch.setattr(settings, "memory_search_org_vector_slots", 1)
        tenant_slots._VECTOR_SCANS["acme"] = 1  # the org's share is in use
        tenant_slots.check_vector_scan("acme")
        with tenant_slots.vector_scan("acme"):
            assert tenant_slots._VECTOR_SCANS == {"acme": 2}


async def test_the_up_front_check_refuses_only_what_a_first_scan_would() -> None:
    tenant_slots._VECTOR_SCANS["acme"] = 2  # the org's share is in use
    tenant_slots.check_vector_scan("acme")  # a worker's search, outside any request
    with tenant_slots.hold("acme"):
        with pytest.raises(RateLimitedError):
            tenant_slots.check_vector_scan("acme")
        started, go_on = asyncio.Event(), asyncio.Event()

        async def deferred() -> None:
            started.set()
            await go_on.wait()
            tenant_slots.check_vector_scan("acme")  # after its request ended: a worker's

        task = asyncio.create_task(deferred())
        await _until_set(started)
        with tenant_slots.hold("acme"):  # a nested request ended in another context
            await _nested_request_ended_elsewhere()
            with pytest.raises(RateLimitedError):  # judged as the outer request
                tenant_slots.check_vector_scan("acme")
    go_on.set()
    await task


def test_a_failing_scan_releases_its_slot() -> None:
    with tenant_slots.hold("acme"):
        for _ in range(3):
            with pytest.raises(ValueError), tenant_slots.vector_scan("acme"):
                raise ValueError("leg failed")
        assert tenant_slots._VECTOR_SCANS == {}


def test_a_scan_outside_a_request_is_not_capped() -> None:
    """A worker's search (source sync's decision mining, the curator) runs outside any
    request, so a busy org never makes a worker give up its pass."""
    with tenant_slots.vector_scan("acme"), tenant_slots.vector_scan("acme"):
        with tenant_slots.vector_scan("acme"):
            assert tenant_slots._VECTOR_SCANS == {}


async def test_a_scan_a_request_task_runs_after_the_request_ended_is_not_capped() -> None:
    """A task the request started and did not join keeps its request's counter; once the
    request ended it scans as a worker does, neither refused nor counted."""
    started = asyncio.Event()
    go_on = asyncio.Event()
    seen: list[dict[str, int]] = []

    async def deferred() -> None:
        started.set()
        await go_on.wait()
        with tenant_slots.vector_scan("acme"):
            seen.append(dict(tenant_slots._VECTOR_SCANS))

    with tenant_slots.hold("acme"):
        task = asyncio.create_task(deferred())
        await _until_set(started)
    tenant_slots._VECTOR_SCANS["acme"] = 2  # the org's share is in use
    go_on.set()
    await task
    assert seen == [{"acme": 2}]


async def test_a_scan_after_a_nested_request_and_its_outer_one_ended_is_not_capped() -> None:
    """A task a nested request (an assistant's tool call) started outlives both requests: it
    walks past every ended request and scans as a worker does."""
    go_on = asyncio.Event()
    seen: list[dict[str, int]] = []

    async def deferred() -> None:
        await go_on.wait()
        with tenant_slots.vector_scan("acme"):
            seen.append(dict(tenant_slots._VECTOR_SCANS))

    with tenant_slots.hold("acme"), tenant_slots.hold("acme"):
        task = asyncio.create_task(deferred())
    tenant_slots._VECTOR_SCANS["acme"] = 2  # the org's share is in use
    go_on.set()
    await task
    assert seen == [{"acme": 2}]


async def test_the_scan_cap_holds_with_the_in_flight_cap_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "tenant_max_concurrent_requests", 0)
    monkeypatch.setattr(settings, "memory_search_org_vector_slots", 1)
    release = asyncio.Event()
    entered = asyncio.Event()
    holder = asyncio.create_task(_request("acme", entered, release))
    await _until_set(entered)
    with tenant_slots.hold("acme"):
        with pytest.raises(RateLimitedError), tenant_slots.vector_scan("acme"):
            pass
    release.set()
    await holder


async def test_the_transport_gate_binds_the_requests_scans() -> None:
    from server.auth.jwt import AuthInfo
    from server.operations.base import Role
    from server.transport import gates

    auth = AuthInfo(
        subject="s", org="acme", namespaces=("n",), roles=(Role.VIEWER,), is_service_account=False
    )
    target = gates.Target(org="acme", namespace="n", named_namespace="n", register_namespace="n")
    with gates.tenant_slot(auth, target), tenant_slots.vector_scan("acme"):
        assert tenant_slots._VECTOR_SCANS == {"acme": 1}
    assert tenant_slots._VECTOR_SCANS == {}


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    """The search fakes, with the fake scan under the real `vector_search`, which takes the
    slot."""
    from server.memory.app import retrieval
    from server.memory.app.retrieval import search as retrieval_search

    state = install_search_fakes(monkeypatch)
    fake = retrieval.vector_search

    async def scan(q: Any, ch: Any) -> Any:
        state.slots_held.append(dict(tenant_slots._VECTOR_SCANS))
        return await fake(q)

    state.slots_held = []
    state.scan = scan
    state.search_module = retrieval_search
    monkeypatch.setattr(retrieval_search, "_vector_search", scan)
    monkeypatch.setattr(retrieval, "vector_search", retrieval_search.vector_search)
    return state


def _input(org: str = "o", query: str = "q") -> MemorySearchInput:
    return MemorySearchInput(
        org=org, namespace="ns", agent="a", query=query, namespace_scope="this", auto_touch=False
    )


async def _search(inp: MemorySearchInput) -> Any:
    from server.memory.app.search import handle_memory_search

    with tenant_slots.hold(inp.org):  # as the transport holds it around the op
        return await handle_memory_search(inp)


async def test_memory_search_scans_on_its_requests_slot(env: SimpleNamespace) -> None:
    await _search(_input())
    assert env.slots_held and all(h == {"o": 1} for h in env.slots_held)
    assert tenant_slots._VECTOR_SCANS == {}


async def test_a_searchs_sub_queries_are_not_refused_once_its_main_leg_ran(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.memory.app.search import handler

    subs = ["red plan price", "blue plan price"]
    enrichment = handler._resolve_query_enrichment

    async def with_sub_queries(*args: Any, **kwargs: Any) -> Any:
        obs_date, intent, parts = await enrichment(*args, **kwargs)
        return obs_date, intent, (*parts[:5], subs, parts[6])

    monkeypatch.setattr(handler, "_resolve_query_enrichment", with_sub_queries)
    texts: list[str] = []
    scan = env.scan

    async def other_requests_fill_the_share(q: Any, ch: Any) -> Any:
        texts.append(q.query_text)
        if len(texts) == 1:  # while the main leg runs, two other requests take the share
            tenant_slots._VECTOR_SCANS["o"] += 2
        return await scan(q, ch)

    monkeypatch.setattr(env.search_module, "_vector_search", other_requests_fill_the_share)
    await _search(_input())
    assert {t for t in texts if t in subs} == set(subs)
    # each sub-query scan took the slot again over the full share rather than answer 429
    sub_scans = [h for h, t in zip(env.slots_held, texts, strict=True) if t in subs]
    assert sub_scans and all(h == {"o": 3} for h in sub_scans)
    assert tenant_slots._VECTOR_SCANS == {"o": 2}  # the other requests' slots


async def test_memory_search_past_the_share_answers_429_before_any_model_call_or_scan(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.memory.app.search import handler

    enriched: list[str] = []
    enrichment = handler._resolve_query_enrichment

    async def model_calls(inp: Any, *args: Any, **kwargs: Any) -> Any:
        enriched.append(inp.org)  # query enrichment, then HyDE and the query embedding
        return await enrichment(inp, *args, **kwargs)

    monkeypatch.setattr(handler, "_resolve_query_enrichment", model_calls)
    monkeypatch.setitem(tenant_slots._VECTOR_SCANS, "o", 2)  # the org's share is in use
    with pytest.raises(RateLimitedError):
        await _search(_input())
    assert env.search_queries == [] and enriched == []  # refused before any model call
    assert tenant_slots._VECTOR_SCANS == {"o": 2}
    await _search(_input("another"))  # another org still searches
    assert env.search_queries


async def test_a_search_with_a_time_field_answers_429_before_embedding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A time field takes memory.search, memory.ask and search.query to `search_at`, whose
    vector leg scans too: at a full share it is refused before the query is embedded."""
    from server.memory.app.search import past_time, pg_validation

    async def admitted(org: str, namespaces: list[str], **_: Any) -> bool:
        return False

    async def embedded(*args: Any) -> Any:
        pytest.fail("the query was embedded")

    monkeypatch.setattr(past_time, "_settled", lambda inp: (inp, 100))
    monkeypatch.setattr(pg_validation, "admit", admitted)
    monkeypatch.setattr(past_time, "_query_vector", embedded)
    monkeypatch.setitem(tenant_slots._VECTOR_SCANS, "o", 2)  # the org's share is in use
    with tenant_slots.hold("o"), pytest.raises(RateLimitedError):
        await past_time.search_at(_input(), SimpleNamespace())  # type: ignore[arg-type]
    assert tenant_slots._VECTOR_SCANS == {"o": 2}


async def test_a_search_with_a_time_field_scans_its_vectors_on_the_requests_slot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app.search import past_time

    held: list[dict[str, int]] = []

    async def candidates(sql: str, params: Any, column: str) -> list[Any]:
        held.append(dict(tenant_slots._VECTOR_SCANS))
        return []

    async def no_settings(_limit: int) -> str:
        return ""

    store = past_time.store
    monkeypatch.setattr(store, "as_of_set", lambda *args, **kwargs: "as_of")
    monkeypatch.setattr(store, "vector_leg", lambda *args: ("SELECT 1", {}))
    monkeypatch.setattr(store, "codes_settings", no_settings)
    monkeypatch.setattr(store, "candidates", candidates)
    inp = _input().model_copy(update={"search_mode": "semantic"})
    instants = SimpleNamespace(world=None, record_ns=0)
    with tenant_slots.hold("o"):
        await past_time._legs(inp, instants, None, [0.1], "m", 0, 60)  # type: ignore[arg-type]
    assert held == [{"o": 1}] and tenant_slots._VECTOR_SCANS == {}


async def test_a_search_with_a_time_field_scans_the_shared_vectors_on_the_requests_slot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The vector leg over the shared copies of the time asked scans too."""
    from server.memory.app import past_time as history
    from server.memory.app.search import past_time

    held: list[dict[str, int]] = []

    async def candidates(sql: str, params: Any, pairs: Any, column: str) -> list[Any]:
        held.append(dict(tenant_slots._VECTOR_SCANS))
        return []

    async def no_settings(_limit: int) -> str:
        return ""

    store = past_time.store
    monkeypatch.setattr(store, "shared_vector_leg", lambda *args: ("SELECT 1", {}))
    monkeypatch.setattr(store, "codes_settings", no_settings)
    monkeypatch.setattr(store, "shared_candidates", candidates)
    inp = _input().model_copy(update={"search_mode": "semantic"})
    search = SimpleNamespace(memory_type=None, excluded_types=())
    shared = history.SharedSet({"k": history.SharedCopy("k", 300, "current", None)}, 100)
    with tenant_slots.hold("o"):
        await past_time._shared_legs(inp, search, shared, [0.1], "m", 60)  # type: ignore[arg-type]
    assert held == [{"o": 1}] and tenant_slots._VECTOR_SCANS == {}


async def test_a_words_only_search_with_a_time_field_is_not_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A lexical search with a time field scans no vector, so a full share does not refuse
    it."""
    from server.memory.app.search import past_time, pg_validation

    class _Searched(Exception):
        pass

    async def admitted(org: str, namespaces: list[str], **_: Any) -> bool:
        return False

    async def no_vector(*args: Any) -> None:
        raise _Searched

    monkeypatch.setattr(past_time, "_settled", lambda inp: (inp, 100))
    monkeypatch.setattr(pg_validation, "admit", admitted)
    monkeypatch.setattr(past_time, "_query_vector", no_vector)
    monkeypatch.setitem(tenant_slots._VECTOR_SCANS, "o", 2)  # the org's share is in use
    inp = _input().model_copy(update={"search_mode": "lexical"})
    with tenant_slots.hold("o"), pytest.raises(_Searched):
        await past_time.search_at(inp, SimpleNamespace())  # type: ignore[arg-type]


async def test_a_refused_time_field_vector_leg_stops_its_words_leg(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The share can fill between the check and the scan: the refused vector leg cancels the
    words leg rather than leave it reading after the 429."""
    from server.memory.app.search import past_time

    words_cancelled = asyncio.Event()

    async def candidates(sql: str, params: Any, column: str) -> list[Any]:
        if column == "score":  # the words leg, still reading
            try:
                await asyncio.sleep(5)
            except asyncio.CancelledError:
                words_cancelled.set()
                raise
        return []

    async def no_settings(_limit: int) -> str:
        return ""

    store = past_time.store
    monkeypatch.setattr(store, "as_of_set", lambda *args, **kwargs: "as_of")
    monkeypatch.setattr(store, "vector_leg", lambda *args: ("SELECT 1", {}))
    monkeypatch.setattr(store, "words_leg", lambda *args: ("SELECT 2", {}))
    monkeypatch.setattr(store, "codes_settings", no_settings)
    monkeypatch.setattr(store, "candidates", candidates)
    monkeypatch.setattr(past_time, "_lexical_score_expr", lambda q, params: "1")
    monkeypatch.setitem(tenant_slots._VECTOR_SCANS, "o", 2)  # filled since the check
    instants = SimpleNamespace(world=None, record_ns=0)
    with tenant_slots.hold("o"), pytest.raises(RateLimitedError):
        await past_time._legs(_input(), instants, None, [0.1], "m", 0, 60)  # type: ignore[arg-type]
    assert words_cancelled.is_set()


async def test_a_refused_time_field_shared_vector_leg_stops_its_words_leg(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With `scope: "shared"` the vector leg over the shared copies is the request's first
    scan: refused, it cancels the words leg over the copies."""
    from server.memory.app import past_time as history
    from server.memory.app.search import past_time

    words_cancelled = asyncio.Event()

    async def candidates(sql: str, params: Any, pairs: Any, column: str) -> list[Any]:
        if column == "score":  # the words leg, still reading
            try:
                await asyncio.sleep(5)
            except asyncio.CancelledError:
                words_cancelled.set()
                raise
        return []

    async def no_settings(_limit: int) -> str:
        return ""

    store = past_time.store
    monkeypatch.setattr(store, "shared_vector_leg", lambda *args: ("SELECT 1", {}))
    monkeypatch.setattr(store, "shared_words_leg", lambda *args: ("SELECT 2", {}))
    monkeypatch.setattr(store, "codes_settings", no_settings)
    monkeypatch.setattr(store, "shared_candidates", candidates)
    monkeypatch.setattr(past_time, "_lexical_score_expr", lambda q, params: "1")
    monkeypatch.setitem(tenant_slots._VECTOR_SCANS, "o", 2)  # filled since the check
    search = SimpleNamespace(memory_type=None, excluded_types=())
    shared = history.SharedSet({"k": history.SharedCopy("k", 300, "current", None)}, 100)
    with tenant_slots.hold("o"), pytest.raises(RateLimitedError):
        await past_time._shared_legs(_input(), search, shared, [0.1], "m", 60)  # type: ignore[arg-type]
    assert words_cancelled.is_set()


def _embedder(embeds: bool) -> Any:
    """`get_embedder` answering a one-number vector, or failing as an unreachable one."""

    async def embed(text: str) -> list[float]:
        return [0.1]

    def get() -> Any:
        if not embeds:
            raise RuntimeError("no embedder")
        return SimpleNamespace(embed=embed)

    return get


@pytest.mark.parametrize("embeds", [True, False])
async def test_memory_asks_identifier_reads_scan_on_the_requests_slot(
    monkeypatch: pytest.MonkeyPatch, embeds: bool
) -> None:
    import server.memory.store as memory_repo
    from server.memory.app.ask import identifiers

    held: list[dict[str, int]] = []

    async def find(**kwargs: Any) -> list[Any]:
        held.append(dict(tenant_slots._VECTOR_SCANS))
        return []

    async def nothing(*args: Any, **kwargs: Any) -> list[Any]:
        return []

    monkeypatch.setattr("server.embedding.get_embedder", _embedder(embeds))
    monkeypatch.setattr(memory_repo, "find_by_identifier", find)
    monkeypatch.setattr(memory_repo, "find_chunks_by_identifier", find)
    monkeypatch.setattr(identifiers, "_read_decisive_chunks", nothing)
    latest: list[dict[str, int]] = []

    async def latest_word(*args: Any, **kwargs: Any) -> list[Any]:
        latest.append(dict(tenant_slots._VECTOR_SCANS))
        return []

    monkeypatch.setattr(identifiers, "_read_latest_word", latest_word)
    with tenant_slots.hold("o"):
        await identifiers._inject_identifier_memories(_input(query="PR 107091"), ["107091"], [])
    # ordered by the question's vector on the slot; with no vector, in length order on none
    assert held and all(h == ({"o": 1} if embeds else {}) for h in held)
    # the latest-word read goes by recency, off the slot
    assert latest == [{}] and tenant_slots._VECTOR_SCANS == {}


@pytest.mark.parametrize("embeds", [True, False])
async def test_memory_asks_mention_window_read_scans_on_the_requests_slot(
    monkeypatch: pytest.MonkeyPatch, embeds: bool
) -> None:
    import server.memory.store as memory_repo
    from server.memory.app.ask import identifiers

    held: list[dict[str, int]] = []

    async def find(**kwargs: Any) -> list[Any]:
        held.append(dict(tenant_slots._VECTOR_SCANS))
        return []

    monkeypatch.setattr("server.embedding.get_embedder", _embedder(embeds))
    monkeypatch.setattr(memory_repo, "find_chunks_by_session_date", find)
    monkeypatch.setattr(identifiers, "is_mention_time_question", lambda q: True)
    question = "what did I say on 2024-05-02?"
    inp = _input(query=question).model_copy(update={"observation_date": "2024-05-10"})
    with tenant_slots.hold("o"):
        await identifiers._mention_window_chunks(inp, question, [])
    assert held == [{"o": 1} if embeds else {}] and tenant_slots._VECTOR_SCANS == {}


async def test_an_ask_a_stored_answer_may_serve_is_not_refused_up_front(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With precedents on, a stored answer may serve the ask with no scan: its memory
    search, if it runs, judges the share."""
    from server.memory.api.models_ask import MemoryAskInput
    from server.memory.app.ask import handler, source_context

    class _Read(Exception):
        pass

    async def knowledge_read(*args: Any, **kwargs: Any) -> Any:
        raise _Read

    monkeypatch.setattr(source_context, "prepare_knowledge", knowledge_read)
    tenant_slots._VECTOR_SCANS["o"] = 2
    inp = MemoryAskInput(org="o", namespace="n", agent="a", query="what is the path")
    with tenant_slots.hold("o"), pytest.raises(_Read):
        await handler.handle_memory_ask(inp.model_copy(update={"precedents": True}))
    with tenant_slots.hold("o"), pytest.raises(RateLimitedError):  # precedents off
        await handler.handle_memory_ask(inp.model_copy(update={"precedents": False}))
    no_synthesis = {"precedents": True, "allow_synthesis": False}  # no stored answer serves
    with tenant_slots.hold("o"), pytest.raises(RateLimitedError):
        await handler.handle_memory_ask(inp.model_copy(update=no_synthesis))
    # With no per-request switch, the server flag for the namespace decides.
    monkeypatch.setattr(settings, "memory_ask_precedents", True)
    monkeypatch.setattr(settings, "memory_ask_precedents_namespaces", "n")
    with tenant_slots.hold("o"), pytest.raises(_Read):
        await handler.handle_memory_ask(inp)
    monkeypatch.setattr(settings, "memory_ask_precedents_namespaces", "other")
    with tenant_slots.hold("o"), pytest.raises(RateLimitedError):
        await handler.handle_memory_ask(inp)
    monkeypatch.setattr(settings, "memory_ask_precedents", False)
    monkeypatch.setattr(settings, "memory_ask_precedents_namespaces", "n")
    with tenant_slots.hold("o"), pytest.raises(RateLimitedError):
        await handler.handle_memory_ask(inp)


async def test_a_corpus_shaped_ask_is_not_refused_before_its_document_answer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A corpus-shaped question may be answered from documents alone: its memory search, if
    it runs, judges the share."""
    from server.memory.api.models_ask import MemoryAskInput
    from server.memory.app.ask import handler, source_context

    class _Read(Exception):
        pass

    async def knowledge_read(*args: Any, **kwargs: Any) -> Any:
        raise _Read

    monkeypatch.setattr(source_context, "prepare_knowledge", knowledge_read)
    monkeypatch.setattr("server.memory.domain.ask_routing.is_corpus_task", lambda q: True)
    tenant_slots._VECTOR_SCANS["o"] = 2
    inp = MemoryAskInput(
        org="o", namespace="n", agent="a", query="summarize the documents", allow_synthesis=True
    )
    with tenant_slots.hold("o"), pytest.raises(_Read):
        await handler.handle_memory_ask(inp)


async def test_the_derived_probes_scan_on_the_requests_slot() -> None:
    """The current-state leg and the temporal-diff operand probe read memory vectors beside
    the legs; each takes the slot, and a refusal fails it open as any error."""
    from server.memory.app.retrieval import derived

    held: list[dict[str, int]] = []

    class _Ch:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[Any]:
            held.append(dict(tenant_slots._VECTOR_SCANS))
            return []

    common = {"org": "o", "namespace": "n", "agent": "a", "user_id": None}
    with tenant_slots.hold("o"):
        await derived.fetch_current_state_observation(
            _Ch(), **common, query_vec=[0.1], embedding_model="m", entity_filter=["x"]
        )
        await derived._resolve_operand_event_date(
            _Ch(), **common, operand_vec=[0.1], embedding_model="m"
        )
    assert held == [{"o": 1}, {"o": 1}]
    tenant_slots._VECTOR_SCANS["o"] = 2  # the org's share is in use
    degradations.begin()
    with tenant_slots.hold("o"):
        assert (
            await derived._resolve_operand_event_date(
                _Ch(), **common, operand_vec=[0.1], embedding_model="m"
            )
            is None
        )
    with tenant_slots.hold("o"):
        assert (
            await derived.fetch_current_state_observation(
                _Ch(), **common, query_vec=[0.1], embedding_model="m", entity_filter=["x"]
            )
            == []
        )
    assert len(held) == 2  # neither refused probe sent its statement
    dropped = " ".join(degradations.current())
    assert "temporal_diff_dropped" in dropped and "current_state_leg_dropped" in dropped


async def test_the_anchor_and_key_match_pools_scan_on_the_requests_slot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The two additive pools read a namespace's embedding rows apart from the vector legs
    (the key-match pool beside them when its gate needs no pool, else after them): each
    statement runs on the request's slot, so the org's count covers them too."""
    import server.core.ch as ch_mod
    from server.memory.app.search.anchor_pool import _run_anchor_pool
    from server.memory.app.search.key_match import _run_key_match_pool

    held: list[dict[str, int]] = []

    class _Ch:
        async def query_all(self, sql: str, params: Any = None) -> list[Any]:
            held.append(dict(tenant_slots._VECTOR_SCANS))
            return [{"any_key": 1}] if "any_key" in sql else []  # a key may qualify

    monkeypatch.setattr(ch_mod, "get_client", lambda: _Ch())
    inp = MemorySearchInput(
        org="o",
        namespace="n",
        agent="a",
        query="what is the user's task worktree path",
        key_match_mode="always",
        search_mode="semantic",
    )
    ctx = SimpleNamespace(
        input=inp,
        all_hits=[],
        actual_work={},
        namespaces=["n"],
        effective_entity_filter=["alice"],
        entity_filter_by_ns={},
        resolved_dates=[],
        query_vec=[0.1],
        embedder=SimpleNamespace(model_name="m"),
        endpoint=None,
        query_shape="",
    )
    with tenant_slots.hold("o"):
        await _run_anchor_pool(ctx)  # type: ignore[arg-type]
        await _run_key_match_pool(ctx)  # type: ignore[arg-type]
    # the anchor read, then the key-match pre-check (keys only, uncounted) and its read
    assert held == [{"o": 1}, {}, {"o": 1}] and tenant_slots._VECTOR_SCANS == {}
    # refused (a request with no scan before, the share in use): each pool drops the
    # namespace's rows, as on any error, and sends no read of the vectors
    held.clear()
    tenant_slots._VECTOR_SCANS["o"] = 2
    degradations.begin()
    with tenant_slots.hold("o"):
        await _run_anchor_pool(ctx)  # type: ignore[arg-type]
        await _run_key_match_pool(ctx)  # type: ignore[arg-type]
    assert held == [{"o": 2}]  # the pre-check alone
    dropped = " ".join(degradations.current())
    assert "anchor_pool_dropped" in dropped and "key_match_dropped" in dropped


async def test_a_refused_pool_read_drops_its_namespace_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A refusal at one namespace's pool read is handled as that namespace's error: the
    other namespaces' reads run to the end."""
    import contextlib

    import server.core.ch as ch_mod
    from server.memory.app.search.anchor_pool import _run_anchor_pool
    from server.memory.app.search.key_match import _run_key_match_pool

    finished: list[str] = []
    refused = iter([True, False, True, False])

    @contextlib.contextmanager
    def _scan(org: str) -> Any:
        if next(refused):
            raise RateLimitedError("full", retry_after_s=1)
        yield

    class _Ch:
        async def query_all(self, sql: str, params: Any = None) -> list[Any]:
            if "any_key" in sql:
                return [{"any_key": 1}]
            for _ in range(5):  # a sibling's failure would cancel the read here
                await asyncio.sleep(0)
            finished.append(params["ns"])
            return []

    monkeypatch.setattr(ch_mod, "get_client", lambda: _Ch())
    monkeypatch.setattr(tenant_slots, "vector_scan", _scan)
    ctx = SimpleNamespace(
        input=MemorySearchInput(
            org="o",
            namespace="n1",
            agent="a",
            query="what is the user's task worktree path",
            key_match_mode="always",
            search_mode="semantic",
        ),
        all_hits=[],
        actual_work={},
        namespaces=["n1", "n2"],
        effective_entity_filter=["alice"],
        entity_filter_by_ns={},
        resolved_dates=[],
        query_vec=[0.1],
        embedder=SimpleNamespace(model_name="m"),
        endpoint=None,
        query_shape="",
    )
    degradations.begin()
    await _run_anchor_pool(ctx)  # type: ignore[arg-type]
    await _run_key_match_pool(ctx)  # type: ignore[arg-type]
    assert finished == ["n2", "n2"]
    dropped = " ".join(degradations.current())
    assert "anchor_pool_dropped" in dropped and "key_match_dropped" in dropped


async def test_digest_descent_scans_on_the_slot_and_the_key_component_pass_does_not(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Descent reads a session's fact vectors: on the slot. The key-match component pass
    reads only the pool's keys: not counted."""
    import contextlib

    import server.core.ch as ch_mod
    from server.memory.app.search import key_match
    from server.memory.app.search.digest_descent import _run_digest_descent

    held: list[dict[str, int]] = []

    class _Ch:
        async def query_all(self, sql: str, params: Any = None) -> list[Any]:
            held.append(dict(tenant_slots._VECTOR_SCANS))
            return []

    monkeypatch.setattr(ch_mod, "get_client", lambda: _Ch())
    monkeypatch.setattr(key_match, "key_match_gate", lambda **kw: "pool_key")
    digest = SimpleNamespace(
        source="summary",
        memory_key="summary:s1",
        namespace="n",
        content_excerpt="t",
        score_components={"summary_cosine": 0.9},
        rank_score=0.9,
    )
    fact = SimpleNamespace(
        source="fact",
        memory_key="task_worktree",
        namespace="n",
        content_excerpt="t",
        score_components={"rank_score_raw": 0.5},
        rank_score=0.5,
    )
    ctx = SimpleNamespace(
        input=MemorySearchInput(
            org="o",
            namespace="n",
            agent="a",
            query="what is the user's task worktree path",
            key_match_mode="gated",
            search_mode="semantic",
        ),
        all_hits=[digest, fact],
        actual_work={},
        namespaces=["n"],
        query_vec=[0.1],
        embedder=SimpleNamespace(model_name="m"),
        endpoint=None,
        query_shape="",
    )
    with tenant_slots.hold("o"):
        await _run_digest_descent(ctx)  # type: ignore[arg-type]
        await key_match._run_key_match_pool(ctx)  # type: ignore[arg-type]
    assert held == [{"o": 1}, {}] and tenant_slots._VECTOR_SCANS == {}
    # a refusal at one session's read drops that session's rows alone: the other's runs on
    finished: list[str] = []
    refused = iter([True, False])

    @contextlib.contextmanager
    def _scan(org: str) -> Any:
        if next(refused):
            raise RateLimitedError("full", retry_after_s=1)
        yield

    class _Slow:
        async def query_all(self, sql: str, params: Any = None) -> list[Any]:
            for _ in range(5):  # a sibling's failure would cancel the read here
                await asyncio.sleep(0)
            finished.append(params["sid"])
            return []

    monkeypatch.setattr(ch_mod, "get_client", lambda: _Slow())
    monkeypatch.setattr(tenant_slots, "vector_scan", _scan)
    ctx.all_hits = [digest, SimpleNamespace(**{**vars(digest), "memory_key": "summary:s2"})]
    degradations.begin()
    await _run_digest_descent(ctx)  # type: ignore[arg-type]
    assert finished == ["s2"] and "digest_descent_dropped" in " ".join(degradations.current())


def _search_query() -> Any:
    from server.memory.domain.search_types import SearchQuery

    return SearchQuery(
        org="o",
        namespace="n",
        scope="shared",
        agent="a",
        embedding_model="m",
        query_vec=[0.1],
        top_k=5,
    )


async def test_the_dashboards_trace_scans_on_the_requests_slot() -> None:
    from server.memory.app.retrieval import search as retrieval_search

    held: list[dict[str, int]] = []

    class _Ch:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[Any]:
            held.append(dict(tenant_slots._VECTOR_SCANS))
            return []

    q = _search_query()
    with tenant_slots.hold("o"):
        assert await retrieval_search.vector_search_trace(q, ch=_Ch()) == []
    assert held == [{"o": 1}]


async def test_the_dashboards_trace_past_the_share_answers_429_before_embedding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.api.models_search import MemorySearchTraceInput
    from server.memory.app.search import trace

    embedded: list[str] = []

    async def embed(*args: Any, **kwargs: Any) -> Any:
        embedded.append("query")
        return [0.1], []

    monkeypatch.setattr(trace, "embed_query", embed)
    monkeypatch.setitem(tenant_slots._VECTOR_SCANS, "o", 2)  # the org's share is in use
    inp = MemorySearchTraceInput(org="o", namespace="ns", agent="a", query="q")
    with tenant_slots.hold("o"), pytest.raises(RateLimitedError):
        await trace.handle_memory_search_trace(inp)
    assert embedded == []


async def test_a_code_asks_memory_enrichment_takes_the_asking_orgs_slot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The deployment's bound memory org is read for every org's `code.ask`: its scan takes
    the asking caller's org's slot (`_asking_org`), so other orgs' asks never fill the
    bound org's share."""
    from server.code.app import answers

    monkeypatch.setattr(settings, "code_ask_memory_namespace", "why")
    monkeypatch.setattr(settings, "code_ask_memory_org", "bound")

    async def reach(org: str, namespace: str, role: Any) -> bool:
        return True

    seen: list[dict[str, int]] = []

    async def search(inp: MemorySearchInput) -> Any:
        # the search's own scans of the bound org run uncounted
        with tenant_slots.vector_scan(inp.org):
            seen.append(dict(tenant_slots._VECTOR_SCANS))
        return SimpleNamespace(abstain=False, results=[])

    monkeypatch.setattr("server.auth.authz.row_reach", reach)
    monkeypatch.setattr("server.memory.app.search.handle_memory_search", search)
    tenant_slots._VECTOR_SCANS["bound"] = 2  # the bound org's share is all in use
    with tenant_slots.hold("asker"):
        await answers._inject_memory_context("why?", "asker")
    assert seen == [{"bound": 2, "asker": 1}]
    # the asking org's share in use: the enrichment is dropped, the ask still answers, and
    # the note keeps its answer out of the cache, as the next ask may get the excerpts
    tenant_slots._VECTOR_SCANS["asker"] = 2
    with tenant_slots.hold("asker"), degradations.unit():
        assert await answers._inject_memory_context("why?", "asker") == answers.MemoryContext()
        assert any("ask_context_dropped" in d for d in degradations.current())
        assert not degradations.keepable()
    assert len(seen) == 1


async def test_a_writes_read_of_the_rows_it_may_restate_is_not_counted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`memory.set_from_messages` reads the stored rows nearest each fact to drop what is
    already stored and find what a forget names; a refusal there would store a duplicate, so
    the read runs outside the count, as a write's conflict check does."""
    from server.memory.app import handlers
    from server.memory.app.retrieval import search as retrieval_search
    from server.memory.store import Identity

    held: list[dict[str, int]] = []

    async def scan(q: Any, ch: Any) -> list[Any]:
        held.append(dict(tenant_slots._VECTOR_SCANS))
        return []

    monkeypatch.setattr(retrieval_search, "_vector_search", scan)
    monkeypatch.setattr(handlers, "get_embedder", lambda: SimpleNamespace(model_name="m"))
    tenant_slots._VECTOR_SCANS["o"] = 2  # the org's share is in use
    identity = Identity(org="o", namespace="n", agent="a")
    with tenant_slots.hold("o"):
        assert await handlers.nearest_existing_rows(identity, "x", 5, query_vec=[0.1]) == []
        # and the request's own count is back after it
        with pytest.raises(RateLimitedError):
            await retrieval_search.vector_search(SimpleNamespace(org="o"))  # type: ignore[arg-type]
    assert held == [{"o": 2}]


def test_an_uncounted_block_that_raises_gives_the_request_its_count_back() -> None:
    tenant_slots._VECTOR_SCANS["o"] = 2  # the org's share is in use
    with tenant_slots.hold("o"):
        with pytest.raises(ConnectionError), tenant_slots.uncounted():
            raise ConnectionError("read failed")
        # the request's next scan counts again, so is refused
        with pytest.raises(RateLimitedError), tenant_slots.vector_scan("o"):
            pass


async def test_a_failing_fact_leg_stops_the_legs_beside_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The fact leg fails: the chunk, lexical and record legs beside it are cancelled before
    the slot goes back, so no scan runs on uncounted."""
    from server.memory.app.retrieval import search as retrieval_search
    from server.memory.domain.search_types import SearchQuery

    stopped = asyncio.Event()

    async def chunks(*args: Any) -> list[Any]:
        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()
        return []

    async def failing() -> list[Any]:
        await asyncio.sleep(0)
        raise RuntimeError("fact leg failed")

    q = SearchQuery(
        org="o",
        namespace="n",
        agent="a",
        scope="private",
        embedding_model="m",
        query_vec=[0.1],
        top_k=5,
        search_mode="semantic",
        execution_planes=("fact", "chunk"),
    )
    monkeypatch.setattr(retrieval_search, "_search_memory_chunks", chunks)
    with pytest.raises(RuntimeError, match="fact leg failed"):
        await retrieval_search._gather_legs(None, q, {}, failing())  # type: ignore[arg-type]
    assert stopped.is_set()


# ---------------------------------------------------------------------------
# The scope-size flag on a write.
# ---------------------------------------------------------------------------


@pytest.fixture
def counts(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The namespace's vector rows the flag's count reads, and the counts it made."""
    state: dict[str, Any] = {"rows": 0, "calls": 0, "fail": False}

    async def count(org: str, namespace: str, *, ch: Any = None) -> int:
        state["calls"] += 1
        state["read_as"] = (ch_mod.query_tag_var.get(), ch_mod.quota_key_var.get())
        state["in_request"] = tenant_slots._REQUEST_SCANS.get() is not None
        if state["fail"]:
            raise RuntimeError("clickhouse down")
        return int(state["rows"])

    monkeypatch.setattr(scan_ceiling.embeddings, "namespace_vector_rows", count)
    monkeypatch.setattr(settings, "namespace_scan_ceiling_rows", 1000)
    monkeypatch.setattr(settings, "namespace_scan_size_ttl_s", 300)
    clock = ManualClock()
    monkeypatch.setattr(scan_ceiling.time, "monotonic", clock.monotonic)
    state["clock"] = clock
    scan_ceiling.reset()
    degradations.begin()
    return state


async def _refreshed() -> None:
    """Let the refreshes the flag started finish, and their done callbacks run."""
    await asyncio.gather(*scan_ceiling._refreshing.values())
    await asyncio.sleep(0)


def _flagged() -> bool:
    return any("namespace_over_scan_ceiling" in d for d in degradations.current())


async def test_the_count_is_read_as_the_org_s_own_and_not_the_writing_request_s(
    counts: dict[str, Any],
) -> None:
    # one count serves every writer of the namespace: none of their tags or keys is on it
    tag = ch_mod.query_tag_var.set("memory.set")
    key = ch_mod.quota_key_var.set("o:alice")
    try:
        with tenant_slots.hold("o"):
            scan_ceiling.flag_write("o", "n")
        await _refreshed()
        assert counts["read_as"] == ("memory.scan_ceiling_count", "o:")
        assert counts["in_request"] is False  # nor in the writing request's scan count
        # the request's own stay as they were
        assert ch_mod.query_tag_var.get() == "memory.set"
    finally:
        ch_mod.query_tag_var.reset(tag)
        ch_mod.quota_key_var.reset(key)


async def test_a_reset_cancels_its_counts_and_leaves_the_next_one_s_entry(
    counts: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    held = asyncio.Event()

    async def count(org: str, namespace: str, *, ch: Any = None) -> int:
        await held.wait()  # each count runs until released
        return 0

    monkeypatch.setattr(scan_ceiling.embeddings, "namespace_vector_rows", count)
    scan_ceiling.flag_write("o", "n")
    first = scan_ceiling._refreshing[("o", "n")]
    scan_ceiling.reset()
    scan_ceiling.flag_write("o", "n")
    second = scan_ceiling._refreshing[("o", "n")]
    # awaited by turns, not with a timeout: the fixture's clock stands still for the loop
    await asyncio.sleep(0)
    assert first.cancelled()
    await asyncio.sleep(0)  # its done callback ran, and left the next count's entry
    assert scan_ceiling._refreshing == {("o", "n"): second}
    held.set()
    await _refreshed()
    assert not scan_ceiling._refreshing


async def test_a_write_is_flagged_from_the_kept_count_and_never_waits_for_it(
    counts: dict[str, Any],
) -> None:
    counts["rows"] = 1001
    scan_ceiling.flag_write("o", "n")
    # nothing kept yet: the count starts beside the answer, which says nothing
    assert not _flagged() and set(scan_ceiling._refreshing) == {("o", "n")}
    await _refreshed()
    scan_ceiling.flag_write("o", "n")
    assert _flagged() and counts["calls"] == 1 and not scan_ceiling._refreshing
    assert "past 1000 vector rows" in degradations.current()[0]
    assert "1001" not in degradations.current()[0]  # the reason names no count
    # and the response carries it on `degraded`
    body = degradations.on_response({"version": 1})
    assert any("memory.search: namespace_over_scan_ceiling" in d for d in body["degraded"])

    degradations.begin()
    scan_ceiling.flag_write("o", "other")  # each namespace its own
    assert not _flagged()


async def test_a_read_is_sized_from_the_kept_count_alone(counts: dict[str, Any]) -> None:
    counts["rows"] = 1001
    # nothing kept yet: the answer is no, and the count starts beside it
    assert not scan_ceiling.past_rows("o", "n", 1000)
    assert set(scan_ceiling._refreshing) == {("o", "n")}
    await _refreshed()
    assert scan_ceiling.past_rows("o", "n", 1000) and counts["calls"] == 1
    assert not scan_ceiling.past_rows("o", "n", 1001)  # at the bound, not past it
    # an expired count still answers while it is counted again
    counts["clock"].advance(300)
    counts["rows"] = 10
    assert scan_ceiling.past_rows("o", "n", 1000) and set(scan_ceiling._refreshing) == {("o", "n")}
    await _refreshed()
    assert not scan_ceiling.past_rows("o", "n", 1000) and counts["calls"] == 2
    # a bound of 0 is off: it answers no and asks for no count
    counts["clock"].advance(300)
    assert not scan_ceiling.past_rows("o", "n", 0)
    assert not scan_ceiling._refreshing and counts["calls"] == 2


async def test_only_a_read_the_codes_can_serve_asks_for_the_namespaces_count(
    counts: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    from server.core.vectors import codes_state, patch_parts
    from server.memory.app.retrieval.fact_sql import _neighbours_from_codes
    from tests.unit.test_memory_search_service import _q

    codes = "SETTINGS vector_search_use_quantized_codes = 1"
    whole = _q(org="o", namespace="n", agent="*", search_mode="bm25_hybrid")
    counts["rows"] = 1001
    bound = SimpleNamespace(memory_search_bm25_codes_min_rows=1000)

    def asks(q: Any, codes_sql: str = codes) -> bool:
        return _neighbours_from_codes(q, codes_sql, bound)

    def coded_and_patch_free() -> None:
        codes_state.set_coded({f"{patch_parts.TABLE}.embedding"})
        patch_parts.set_reading(0)

    # a narrowed search, a search at another time and an exact read never ask
    coded_and_patch_free()
    for q in (
        _q(org="o", namespace="n", agent="bot", search_mode="bm25_hybrid"),
        _q(org="o", namespace="n", agent="*", user_id="u", search_mode="bm25_hybrid"),
        _q(org="o", namespace="n", agent="*", session_ids=["s"], search_mode="bm25_hybrid"),
        _q(org="o", namespace="n", scope="shared", agent="*", search_mode="bm25_hybrid"),
        _q(org="o", namespace="n", agent="*", as_of_set=("SELECT 1", {})),
    ):
        assert not asks(q)
    assert not asks(whole, "")
    # nor does a read of a column without codes, of one never read, or of a table whose
    # last reading found a patch part or failed
    for reading in (set(), None):
        codes_state.set_coded(reading)
        assert not asks(whole)
    for reading in (1, None):
        coded_and_patch_free()
        patch_parts.set_reading(reading)
        assert not asks(whole)
    assert not scan_ceiling._refreshing and counts["calls"] == 0

    # the read the codes serve asks: no count yet answers as for a smaller namespace
    coded_and_patch_free()
    assert not asks(whole)
    assert set(scan_ceiling._refreshing) == {("o", "n")}
    await _refreshed()
    assert asks(whole) and counts["calls"] == 1
    scan_ceiling._keep(("o", "n"), 1000)  # at the bound, not past it
    assert not asks(whole)
    # the scan ceiling, which flags writes, is another bound: it does not size this read
    scan_ceiling._keep(("o", "n"), 1001)
    monkeypatch.setattr(settings, "namespace_scan_ceiling_rows", 10_000_000)
    assert asks(whole)
    bound.memory_search_bm25_codes_min_rows = 0  # off
    assert not asks(whole)


async def test_a_namespace_at_the_ceiling_is_not_flagged(counts: dict[str, Any]) -> None:
    counts["rows"] = 1000  # at the ceiling, not past it, as namespace.audit counts it
    scan_ceiling.flag_write("o", "n")
    await _refreshed()
    scan_ceiling.flag_write("o", "n")
    assert counts["calls"] == 1 and not _flagged()


async def test_the_count_is_kept_for_its_ttl_then_counted_again(counts: dict[str, Any]) -> None:
    clock = counts["clock"]
    counts["rows"] = 5000
    scan_ceiling.flag_write("o", "n")
    await _refreshed()
    clock.advance(299)
    scan_ceiling.flag_write("o", "n")
    assert counts["calls"] == 1
    clock.advance(1)
    counts["rows"] = 10  # the namespace shrank
    degradations.begin()
    scan_ceiling.flag_write("o", "n")
    scan_ceiling.flag_write("o", "n")  # one refresh at a time
    assert _flagged()  # judged on the kept count until the new one lands
    await _refreshed()
    assert counts["calls"] == 2
    degradations.begin()
    scan_ceiling.flag_write("o", "n")
    assert not _flagged()


async def test_a_failed_count_flags_nothing_and_waits_a_ttl(counts: dict[str, Any]) -> None:
    clock = counts["clock"]
    counts["rows"] = 5000
    scan_ceiling.flag_write("o", "n")
    await _refreshed()
    clock.advance(400)
    counts["fail"] = True
    scan_ceiling.flag_write("o", "n")
    await _refreshed()
    degradations.begin()
    scan_ceiling.flag_write("o", "n")
    assert not _flagged()  # no write is judged by the old count
    await _refreshed()
    assert counts["calls"] == 2  # and the failed count is not asked for again at once
    clock.advance(400)
    scan_ceiling.flag_write("o", "n")
    await _refreshed()
    assert counts["calls"] == 3  # but is a TTL later


async def test_a_failed_first_count_flags_nothing_and_waits_a_ttl(
    counts: dict[str, Any],
) -> None:
    clock = counts["clock"]
    counts["rows"] = 5000
    counts["fail"] = True
    scan_ceiling.flag_write("o", "n")
    await _refreshed()
    scan_ceiling.flag_write("o", "n")
    await _refreshed()
    assert counts["calls"] == 1 and not _flagged()
    clock.advance(400)
    counts["fail"] = False
    scan_ceiling.flag_write("o", "n")
    await _refreshed()
    degradations.begin()
    scan_ceiling.flag_write("o", "n")
    assert counts["calls"] == 2 and _flagged()


async def test_the_flag_is_off_at_zero(
    counts: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "namespace_scan_ceiling_rows", 0)
    scan_ceiling.flag_write("o", "n")
    assert not scan_ceiling._refreshing and counts["calls"] == 0 and not _flagged()


async def test_bulk_set_flags_its_namespace_when_it_stores_a_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.api.models_bulk import (
        MemoryBulkSetInput,
        MemoryBulkSetOutput,
        _BulkSetResult,
    )
    from server.memory.app import bulk_set

    flagged: list[tuple[str, str]] = []
    passed: list[dict[str, Any]] = []

    async def written(input: MemoryBulkSetInput, **kwargs: Any) -> MemoryBulkSetOutput:
        passed.append(kwargs)
        # A namespace of "merged" stands for a batch whose every entry merged into a stored
        # row; in the others the first entry merged and the second stored a row.
        stored = "" if input.namespace == "merged" else "id-1"
        return MemoryBulkSetOutput(
            written=[
                _BulkSetResult(memory_key="k", version=0, memory_id=""),
                _BulkSetResult(memory_key="k2", version=1, memory_id=stored),
            ]
        )

    monkeypatch.setattr(bulk_set, "_write_batch", written)
    monkeypatch.setattr(scan_ceiling, "flag_write", lambda org, ns: flagged.append((org, ns)))
    entries = [{"memory_key": "k", "value": "v"}, {"memory_key": "k2", "value": "v2"}]
    base = {"org": "o", "agent": "a", "entries": entries}
    await bulk_set.handle_memory_bulk_set(MemoryBulkSetInput(**base, namespace="n"))
    await bulk_set.handle_memory_bulk_set(MemoryBulkSetInput(**base, namespace="n"), dry_run=True)
    await bulk_set.handle_memory_bulk_set(MemoryBulkSetInput(**base, namespace="merged"))
    assert flagged == [("o", "n")]
    # the wrapper passes every option through to the write
    await bulk_set.handle_memory_bulk_set(
        MemoryBulkSetInput(**base, namespace="merged"),
        dry_run=True,
        conflict_check_cap=3,
        reinforce=False,
        strict_append=True,
        entity_types={"k": {"billing api": "service"}},
    )
    assert passed[-1] == {
        "dry_run": True,
        "conflict_check_cap": 3,
        "reinforce": False,
        "strict_append": True,
        "entity_types": {"k": {"billing api": "service"}},
    }


class _Recorder:
    """A ClickHouse client that keeps the statement it is sent and answers nothing."""

    def __init__(self) -> None:
        self.sql = ""
        self.params: dict[str, Any] = {}

    async def query_one(self, sql: str, params: dict[str, Any]) -> None:
        self.sql, self.params = sql, params


async def test_the_count_reads_without_final_and_is_0_when_no_row_answers() -> None:
    from server.memory.store.embeddings import namespace_vector_rows

    ch = _Recorder()
    assert await namespace_vector_rows("o", "n", ch=ch) == 0
    assert "FINAL" not in ch.sql


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
async def test_the_count_is_every_vector_row_of_the_namespace() -> None:
    from server.memory.store.embeddings import namespace_vector_rows

    ch = _Recorder()
    await namespace_vector_rows("o", "n", ch=ch)
    rows = [
        ("o", "n", "a", 1, "NULL", "m", 3072, "private"),
        # The scan reads all four under FINAL and filters after it: a version not merged
        # away yet, a tombstone, a re-embed's old model and a row with `embedding_dim` 0.
        ("o", "n", "a", 2, "NULL", "m", 3072, "private"),
        ("o", "n", "b", 1, "now()", "m", 3072, "private"),
        ("o", "n", "a", 1, "NULL", "old", 3072, "private"),
        ("o", "n", "c", 1, "NULL", "m", 0, "private"),
        # the other scope: a scan of one scope may read its granules too
        ("o", "n", "s", 1, "NULL", "m", 3072, "shared"),
        ("o", "n", "t", 1, "NULL", "m", 3072, "shared"),
        ("o", "other", "a", 1, "NULL", "m", 3072, "private"),
        ("x", "n", "a", 1, "NULL", "m", 3072, "private"),
    ]
    inserts = [
        "INSERT INTO loom.memory_embeddings (org, namespace, memory_key, version, "
        "tombstoned_at, embedding_model, embedding_dim, scope, embedding, "
        f"memory_key_embedding) SELECT '{o}', '{n}', '{k}', {v}, {t}, '{m}', {d}, '{sc}', "
        "arrayWithConstant(3072, 0.5), arrayWithConstant(3072, 0.5)"
        for o, n, k, v, t, m, d, sc in rows
    ]
    # no merge may fold the two versions into one before the count
    setup = [*EMBEDDINGS, "SYSTEM STOP MERGES loom.memory_embeddings", *inserts]
    out = run(setup, ch.sql, ch.params)
    assert [int(r["vector_rows"]) for r in out] == [7]
    empty = run(setup, ch.sql, {**ch.params, "ns": "none"})
    assert [int(r["vector_rows"]) for r in empty] == [0]


def _kept_counts(*namespaces: str) -> bool:
    """The kept counts are exactly these namespaces'. A check reads an entry, so list them
    least recently read first to leave the order as it was."""
    kept = scan_ceiling._counts
    return len(kept) == len(namespaces) and all(("o", ns) in kept for ns in namespaces)


async def test_the_kept_counts_are_bounded(
    counts: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "namespace_scan_size_max_namespaces", 2)
    for ns in ("a", "b", "c"):
        await scan_ceiling.refresh("o", ns)
    assert _kept_counts("b", "c")  # the oldest went
    await scan_ceiling.refresh("o", "c")  # a kept namespace counted again evicts none
    assert _kept_counts("b", "c")
    await scan_ceiling.refresh("o", "b")  # counted again, b is now newer than c
    await scan_ceiling.refresh("o", "d")
    assert _kept_counts("b", "d")  # the oldest count went
    # A bound lowered live: a new namespace evicts both kept counts, ...
    monkeypatch.setattr(settings, "namespace_scan_size_max_namespaces", 1)
    await scan_ceiling.refresh("o", "e")
    assert _kept_counts("e")
    monkeypatch.setattr(settings, "namespace_scan_size_max_namespaces", 3)
    for ns in ("f", "g"):
        await scan_ceiling.refresh("o", ns)
    # ... and a kept namespace counted again evicts the others past it
    monkeypatch.setattr(settings, "namespace_scan_size_max_namespaces", 1)
    await scan_ceiling.refresh("o", "g")
    assert _kept_counts("g")


async def test_the_counts_running_at_once_are_bounded(
    counts: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "namespace_scan_size_max_counts", 2)
    for ns in ("a", "b", "c"):
        scan_ceiling.flag_write("o", ns)
    # the third write found two counts running and sent none
    assert set(scan_ceiling._refreshing) == {("o", "a"), ("o", "b")}
    await _refreshed()
    scan_ceiling.flag_write("o", "c")  # a later write counts it
    await _refreshed()
    assert counts["calls"] == 3 and ("o", "c") in scan_ceiling._counts


# ---------------------------------------------------------------------------
# The scope ceiling: a whole-namespace search past it answers 422.
# ---------------------------------------------------------------------------


@pytest.fixture
def ceiling(counts: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    """The search fakes with an embedder that counts its calls, the trace's vector leg
    faked, and a scope ceiling of 1,000 vector rows."""
    from server.memory.app import retrieval
    from tests.unit._memory_search_pkg import patch_handler_name

    state = install_search_fakes(monkeypatch)
    state.embeds = 0
    state.traces = []

    class _Embedder:
        model_name = "fake-embed"

        async def embed(self, text: str) -> list[float]:
            state.embeds += 1
            return [0.1] * 8

    async def trace_leg(q: Any) -> list[Any]:
        state.traces.append(q)
        return []

    patch_handler_name(monkeypatch, "get_embedder", lambda: _Embedder())
    monkeypatch.setattr(retrieval, "vector_search_trace", trace_leg)
    monkeypatch.setattr(settings, "search_scope_ceiling_rows", 1000)
    state.counts = counts
    return state


async def _keep(counts: dict[str, Any], rows: int) -> None:
    """Keep a count of `rows` vector rows for the namespace "ns"."""
    counts["rows"] = rows
    await scan_ceiling.refresh("o", "ns")


def _whole(**fields: Any) -> MemorySearchInput:
    """A memory.search that names no agent, user or session: it reads the whole namespace."""
    return MemorySearchInput(
        org="o", namespace="ns", query="q", namespace_scope="this", auto_touch=False, **fields
    )


async def _op_search(inp: MemorySearchInput) -> Any:
    from server.memory.app.search import handle_memory_search_op

    with tenant_slots.hold(inp.org):
        return await handle_memory_search_op(inp)


async def _trace(**fields: Any) -> Any:
    from server.memory.api.models_search import MemorySearchTraceInput
    from server.memory.app.search import handle_memory_search_trace

    inp = MemorySearchTraceInput(org="o", namespace="ns", query="q", **fields)
    with tenant_slots.hold("o"):
        return await handle_memory_search_trace(inp)


async def test_a_whole_namespace_search_past_the_ceiling_answers_422_before_any_work(
    ceiling: SimpleNamespace,
) -> None:
    from server.core.errors import ScopeTooLargeError, ValidationError

    await _keep(ceiling.counts, 1001)
    with pytest.raises(ScopeTooLargeError) as caught:
        await _op_search(_whole())
    e = caught.value
    assert isinstance(e, ValidationError)
    assert e.code == "SCOPE_TOO_LARGE" and e.status_code == 422
    detail = e.to_detail()
    assert detail["field"] == "read_scope"
    assert detail["vector_rows"] == 1001 and detail["ceiling"] == 1000
    assert "read_scope" in e.message and "user_id" in e.message
    # refused before the slot, the embedding and the scan
    assert ceiling.embeds == 0 and ceiling.search_queries == []
    assert tenant_slots._VECTOR_SCANS == {}


async def test_a_count_at_the_ceiling_serves_and_one_past_it_refuses(
    ceiling: SimpleNamespace,
) -> None:
    from server.core.errors import ScopeTooLargeError

    await _keep(ceiling.counts, 1000)
    await _op_search(_whole())
    assert ceiling.search_queries
    await _keep(ceiling.counts, 1001)
    with pytest.raises(ScopeTooLargeError):
        await _op_search(_whole())


async def test_every_memory_search_answer_carries_its_coverage(ceiling: SimpleNamespace) -> None:
    """The op's answer ends with one finished block: its memory leg, and for an empty
    answer the sentence that says so."""
    from server.core.read_envelope import ABSENCE_SENTENCE

    await _keep(ceiling.counts, 10)
    out = await _op_search(_whole())
    assert out.coverage is not None and out.coverage.complete
    assert [(leg.leg, leg.state, leg.hits) for leg in out.coverage.legs] == [
        ("memory", "searched", 0)
    ]
    assert out.coverage.summary.endswith(ABSENCE_SENTENCE)
    assert "coverage" in out.model_dump()


@pytest.mark.parametrize(
    "fields",
    [
        {"read_scope": "own_user", "user_id": "alice"},
        {"read_scope": "own_session", "user_id": "alice", "session_id": "s1"},
        {"user_id": "alice"},
        {"session_id": "s1"},
        {"session_ids": ["s1", "s2"]},
        {"agent": "a"},
        {"scope": "shared"},
    ],
)
async def test_each_narrowing_serves_past_the_ceiling(
    ceiling: SimpleNamespace, fields: dict[str, Any]
) -> None:
    await _keep(ceiling.counts, 5000)
    await _op_search(_whole(**fields))
    assert ceiling.search_queries


async def test_a_token_pinned_to_its_user_serves_past_the_ceiling(
    ceiling: SimpleNamespace,
) -> None:
    from server.auth.jwt import AuthInfo
    from server.operations.base import Role
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import gates

    await _keep(ceiling.counts, 5000)
    token = AuthInfo(
        subject="sa:backend",
        org="o",
        namespaces=("ns",),
        roles=(Role.VIEWER,),
        is_service_account=True,
        read_user_id="alice",
    )
    pinned = gates.read_scope(OPERATIONS_BY_NAME["memory.search"], token, _whole())
    assert pinned.user_id == "alice"
    await _op_search(pinned)
    assert ceiling.search_queries


@pytest.mark.parametrize(
    "fields",
    [
        {"memory_type": "semantic"},
        {"tags": ["t"]},
        {"run_id": "r1"},
        {"category": "c"},
        {"agent": "*"},
        {"agent": "-"},
        {"agent": ""},
        # the wire's spellings of no user or session, which the read drops
        {"user_id": "-"},
        {"user_id": ""},
        {"session_id": "-"},
        {"session_id": ""},
    ],
)
async def test_filters_off_the_sort_key_still_refuse(
    ceiling: SimpleNamespace, fields: dict[str, Any]
) -> None:
    from server.core.errors import ScopeTooLargeError

    await _keep(ceiling.counts, 5000)
    with pytest.raises(ScopeTooLargeError):
        await _op_search(_whole(**fields))


@pytest.mark.parametrize("scope", ["private", "shared"])
@pytest.mark.parametrize("agent", ["", "*", "-", "a"])
@pytest.mark.parametrize("user_id", [None, "", "-", "u"])
@pytest.mark.parametrize("session_id", [None, "", "-", "s"])
@pytest.mark.parametrize("session_ids", [[], ["s1"]])
async def test_the_op_refuses_exactly_the_searches_whose_where_reads_the_whole_namespace(
    ceiling: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
    scope: str,
    agent: str,
    user_id: str | None,
    session_id: str | None,
    session_ids: list[str],
) -> None:
    from server.core.errors import ScopeTooLargeError
    from server.memory.domain.search_sql import _build_where

    fields = {
        "scope": scope,
        "agent": agent,
        "user_id": user_id,
        "session_id": session_id,
        "session_ids": session_ids,
    }
    # The search as it reads with the ceiling off, after the op settled its filters.
    monkeypatch.setattr(settings, "search_scope_ceiling_rows", 0)
    await _op_search(_whole(**fields))
    where, _ = _build_where(ceiling.search_queries[-1])
    narrowing = ("e.agent =", "e.user_id =", "e.session_id =", "e.session_id IN")
    narrowed = any(clause.startswith(narrowing) for clause in where)
    monkeypatch.setattr(settings, "search_scope_ceiling_rows", 1000)
    await _keep(ceiling.counts, 5000)
    try:
        await _op_search(_whole(**fields))
        refused = False
    except ScopeTooLargeError:
        refused = True
    assert refused is (scope == "private" and not narrowed)


async def test_the_first_search_serves_and_starts_the_count_the_next_one_is_judged_on(
    ceiling: SimpleNamespace,
) -> None:
    from server.core.errors import ScopeTooLargeError

    ceiling.counts["rows"] = 1001
    await _op_search(_whole())  # nothing kept yet in this process: the count starts
    assert ceiling.search_queries
    await _refreshed()
    assert ceiling.counts["calls"] == 1
    with pytest.raises(ScopeTooLargeError):
        await _op_search(_whole())
    assert ceiling.counts["calls"] == 1


async def test_a_failed_count_serves_until_its_ttl_passes(ceiling: SimpleNamespace) -> None:
    from server.core.errors import ScopeTooLargeError

    clock = ceiling.counts["clock"]
    ceiling.counts["rows"] = 5000
    ceiling.counts["fail"] = True
    await _op_search(_whole())
    await _refreshed()
    ceiling.counts["fail"] = False
    clock.advance(299)
    await _op_search(_whole())  # the failed count is kept as 0 for a TTL
    assert ceiling.counts["calls"] == 1 and not scan_ceiling._refreshing
    clock.advance(1)
    await _op_search(_whole())
    await _refreshed()
    with pytest.raises(ScopeTooLargeError):
        await _op_search(_whole())
    assert ceiling.counts["calls"] == 2


async def test_an_expired_count_judges_while_its_one_refresh_runs(
    ceiling: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core.errors import ScopeTooLargeError

    await _keep(ceiling.counts, 5000)
    ceiling.counts["clock"].advance(300)
    for _ in range(2):  # one refresh at a time
        with pytest.raises(ScopeTooLargeError):
            await _op_search(_whole())
    assert set(scan_ceiling._refreshing) == {("o", "ns")}
    await _refreshed()
    assert ceiling.counts["calls"] == 2
    # nor while the process runs as many counts as it may
    monkeypatch.setattr(settings, "namespace_scan_size_max_counts", 1)
    held = asyncio.Event()

    async def slow(org: str, namespace: str, *, ch: Any = None) -> int:
        await held.wait()
        return 0

    monkeypatch.setattr(scan_ceiling.embeddings, "namespace_vector_rows", slow)
    scan_ceiling.flag_write("o", "other")
    ceiling.counts["clock"].advance(300)
    with pytest.raises(ScopeTooLargeError):
        await _op_search(_whole())
    assert set(scan_ceiling._refreshing) == {("o", "other")}
    held.set()
    await _refreshed()


async def test_the_ceiling_is_off_at_zero_and_read_live(
    ceiling: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "search_scope_ceiling_rows", 0)
    await _op_search(_whole())
    assert not scan_ceiling._refreshing and ceiling.counts["calls"] == 0
    monkeypatch.setattr(settings, "search_scope_ceiling_rows", 1000)
    await _keep(ceiling.counts, 1500)
    monkeypatch.setattr(settings, "search_scope_ceiling_rows", 2000)  # raised at run time
    await _op_search(_whole())
    assert ceiling.search_queries


async def test_the_write_flag_and_the_search_ceiling_are_apart(
    ceiling: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core.errors import ScopeTooLargeError

    monkeypatch.setattr(settings, "namespace_scan_ceiling_rows", 25_000)
    monkeypatch.setattr(settings, "search_scope_ceiling_rows", 1_000_000)
    await _keep(ceiling.counts, 100_000)
    scan_ceiling.flag_write("o", "ns")
    assert _flagged()
    await _op_search(_whole())  # flagged on a write, served on a search
    monkeypatch.setattr(settings, "namespace_scan_ceiling_rows", 0)
    monkeypatch.setattr(settings, "search_scope_ceiling_rows", 1000)
    with pytest.raises(ScopeTooLargeError):
        await _op_search(_whole())


async def test_a_parked_page_serves_past_the_ceiling(
    ceiling: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.memory.api.models_search import MemorySearchOutput
    from server.memory.app.search import handler

    served: list[str] = []
    kept = MemorySearchOutput(results=[], embedding_model="fake")

    async def parked(inp: Any) -> Any:
        served.append(inp.page)
        return kept

    monkeypatch.setattr(handler, "_serve_parked_page", parked)
    await _keep(ceiling.counts, 5000)
    assert await _op_search(_whole(page="p1")) is kept
    assert served == ["p1"]


async def test_a_whole_namespace_trace_past_the_ceiling_answers_422_before_any_work(
    ceiling: SimpleNamespace,
) -> None:
    from server.core.errors import ScopeTooLargeError

    await _keep(ceiling.counts, 5000)
    for agent in ("*", "-", ""):  # the trace reads agent '' unrewritten: judged alike
        with pytest.raises(ScopeTooLargeError):
            await _trace(agent=agent)
    assert ceiling.embeds == 0 and ceiling.traces == []
    assert tenant_slots._VECTOR_SCANS == {}


@pytest.mark.parametrize(
    "fields", [{"user_id": "alice"}, {"session_id": "s1"}, {"agent": "a"}, {"scope": "shared"}]
)
async def test_a_narrowed_trace_serves_past_the_ceiling(
    ceiling: SimpleNamespace, fields: dict[str, Any]
) -> None:
    await _keep(ceiling.counts, 5000)
    await _trace(**fields)
    assert len(ceiling.traces) == 1


async def test_a_trace_under_a_token_pinned_to_its_user_serves_past_the_ceiling(
    ceiling: SimpleNamespace,
) -> None:
    from server.auth.context import current_auth_var
    from server.auth.jwt import AuthInfo
    from server.operations.base import Role

    await _keep(ceiling.counts, 5000)
    token = AuthInfo(
        subject="sa:backend",
        org="o",
        namespaces=("ns",),
        roles=(Role.VIEWER,),
        is_service_account=True,
        read_user_id="alice",
    )
    bound = current_auth_var.set(token)
    try:
        await _trace()  # the trace pins the token's user before it is judged
    finally:
        current_auth_var.reset(bound)
    assert [q.user_id for q in ceiling.traces] == ["alice"]


async def test_an_internal_search_is_not_bounded(ceiling: SimpleNamespace) -> None:
    from server.memory.app.search import handle_memory_search

    await _keep(ceiling.counts, 5000)
    with tenant_slots.hold("o"):  # as memory.ask's pool or context.pack calls it
        await handle_memory_search(_whole())
    assert ceiling.search_queries


@pytest.mark.parametrize("name", ["memory.search", "memory.search_trace"])
async def test_the_ops_handlers_refuse_and_http_answers_422(
    ceiling: SimpleNamespace, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from server.core.errors import ScopeTooLargeError
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import http as http_mod

    await _keep(ceiling.counts, 5000)
    op = OPERATIONS_BY_NAME[name]
    with tenant_slots.hold("o"), pytest.raises(ScopeTooLargeError):
        await op.handler(op.input_model(org="o", namespace="ns", query="q"))

    monkeypatch.setattr(settings, "auth_required", False)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: False)
    app = FastAPI()
    app.include_router(http_mod.build_router())
    r = TestClient(app).post(f"/v1/{name}", json={"org": "o", "namespace": "ns", "query": "q"})
    assert r.status_code == 422, r.text
    detail = r.json()["detail"]
    assert detail["code"] == "SCOPE_TOO_LARGE" and detail["field"] == "read_scope"
    assert detail["vector_rows"] == 5000 and detail["ceiling"] == 1000


def test_the_python_sdk_reads_it_as_a_validation_error_and_does_not_retry_it() -> None:
    from loom.errors import ValidationError as SDKValidationError
    from loom.errors import from_response
    from loom.retry import RetryPolicy

    body = {"detail": {"code": "SCOPE_TOO_LARGE", "message": "m", "field": "read_scope"}}
    assert isinstance(from_response(body, 422), SDKValidationError)
    assert 422 not in RetryPolicy().statuses


# ---------------------------------------------------------------------------
# Ops that drop the part that searched.
# ---------------------------------------------------------------------------


async def test_context_pack_drops_its_memory_and_procedure_sections_on_a_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.api.models_context import ContextPackInput
    from server.memory.app import context_pack

    async def scanning(st: Any) -> None:
        with tenant_slots.vector_scan("o"):
            st.put("memories", "never served", source_count=1)

    monkeypatch.setattr(context_pack, "_pack_memories", scanning)
    monkeypatch.setattr(context_pack, "_pack_procedures", scanning)
    release = asyncio.Event()
    entered = [asyncio.Event(), asyncio.Event()]
    holders = [asyncio.create_task(_request("o", e, release)) for e in entered]
    await _until_set(*entered)
    degradations.begin()
    try:
        with tenant_slots.hold("o"):  # the org's share is in use: the pack's first scan
            out = await context_pack.handle_context_pack(
                ContextPackInput(
                    org="o",
                    namespace="ns",
                    agent="a",
                    query="q",
                    only_sections=["memories", "procedures"],
                )
            )
    finally:
        release.set()
        await asyncio.gather(*holders)
    # answered, not 429: both sections dropped and named on `degraded`
    assert "memories" not in out.sections and "procedures" not in out.sections
    noted = degradations.current()
    assert sorted(noted) == [
        f"context.pack: {name}_dropped (RATE_LIMITED: org 'o' already has 2 requests "
        "scanning memory vectors on this server; retry shortly)"
        for name in ("memories", "procedures")
    ]


async def test_search_query_drops_its_memory_leg_on_a_refusal_and_names_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.api.models_conversations import ConversationSearchOutput
    from server.knowledge.api.models_knowledge import KnowledgeSearchOutput
    from server.knowledge.app import knowledge_search, source_access
    from server.memory.api.models_search import MemorySearchOutput
    from server.memory.app.loom_search import fanout

    async def resolve(inp: Any) -> knowledge_search.SearchRequest:
        return knowledge_search.SearchRequest(inp.model_copy(deep=True), (inp.namespace,), ())

    kept: list[tuple[bool, bool]] = []

    async def prepare(
        org: str, namespaces: Any, *, keeps_stale: bool = False, counts_left_out: bool = False
    ) -> source_access.ReadPlan:
        kept.append((keeps_stale, counts_left_out))
        return source_access.ReadPlan(org, keeps_stale=keeps_stale)

    async def leaf(request: Any, plan: Any) -> knowledge_search.CheckedSearch:
        output = KnowledgeSearchOutput(results=[], embedding_model="fake")
        return knowledge_search.CheckedSearch(output, None, SimpleNamespace(marked=False), [], 0)

    async def memory(*_args: Any, **_kwargs: Any) -> MemorySearchOutput:
        with tenant_slots.vector_scan("o"):  # the memory search's first scan
            return MemorySearchOutput(results=[], embedding_model="fake")

    async def namespaces(org: str, namespace: str, *_args: Any) -> tuple[list[str], list[str]]:
        return [namespace], []

    async def profile(*_args: Any, **_kwargs: Any) -> list[dict[str, Any]]:
        return []

    async def conversations(*_args: Any, **_kwargs: Any) -> ConversationSearchOutput:
        return turns_found()

    monkeypatch.setattr(knowledge_search, "resolve_search", resolve)
    monkeypatch.setattr(knowledge_search, "run_checked_search", leaf)
    monkeypatch.setattr("server.memory.app.loom_search.plan.prepare", prepare)
    monkeypatch.setattr("server.auth.fanout.namespaces_to_search", namespaces)
    monkeypatch.setattr(fanout, "memory_with_repo_decisions", memory)
    monkeypatch.setattr(fanout, "search_profile", profile)
    monkeypatch.setattr(fanout, "_conversation_leg", conversations)
    monkeypatch.setattr(fanout, "request_scope", lambda: SimpleNamespace(narrowed=False))
    release = asyncio.Event()
    entered = [asyncio.Event(), asyncio.Event()]
    holders = [asyncio.create_task(_request("o", e, release)) for e in entered]
    await _until_set(*entered)
    degradations.begin()
    try:
        with tenant_slots.hold("o"):  # the org's share is in use
            payload, _ = await fanout.search_sections(
                await search_plan(
                    org="o",
                    namespace="ns",
                    agent="a",
                    query="q",
                    top_k=5,
                    tags=[],
                    kinds_first=[],
                    namespace_scope="this",
                    recipe="",
                    bodies="excerpt",
                    page="",
                    explain=False,
                    repo_namespace="",
                    tracker_plan=None,
                ),
                NO_DEADLINE,
            )
    finally:
        release.set()
        await asyncio.gather(*holders)
    # answered, not 429: the memory section carries the error, code first, the other
    # sections stay, and the response names the dropped leg on `degraded`
    assert payload["memory"]["results"] == []
    assert payload["memory"]["error"].startswith("RATE_LIMITED")
    assert payload["knowledge"]["results"] == [] and "error" not in payload["knowledge"]
    # The knowledge section counts the copies a stale list holds back, and those the
    # request's per-item scope leaves out.
    assert kept == [(True, True)]
    assert any("loom_search: memory_leg_dropped" in d for d in degradations.current())
