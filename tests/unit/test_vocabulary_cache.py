"""The vocabulary cache (`identity.app.vocabulary`): the presence read that keeps a
namespace without vocabulary at one cached read, the per-namespace generation a register
moves, one build per key, the byte bound, the failure memo, and the manifest cache."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from typing import Any

import pytest

from server.code.app.repo_scope import Repository
from server.code.domain.index.repos import RegistryUnread
from server.identity.app import namespace_ontology
from server.identity.app import vocabulary as voc
from server.identity.domain import vocabulary_render as render
from server.identity.domain.vocabulary_compile import CompiledVocabulary, compile_vocabulary
from server.identity.domain.vocabulary_match import MATCH_TEXT_CHARS
from server.identity.store import ontology as store
from server.identity.store import ontology_refs as refs_store
from server.settings import settings

ORG, NS = "acme", "billing"
REPO = "aaaaaaaaaa"


def _row(name: str, **fields: Any) -> dict[str, Any]:
    return {
        "kind": "entity_type",
        "name": name,
        "status": "accepted",
        "aliases": [],
        "transitive": False,
        "usage_notes": "notes",
        "code_refs": [],
        "description": "",
        "total": 1,
        **fields,
    }


class Store:
    """The reads the cache makes, counted; `present`, `rows`, `states` and the failures
    are what they answer. A gate, when set, holds the build's read until it is opened, and
    `started`, when set, is set as the build's read starts."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.present: bool = True
        self.rows: list[dict[str, Any]] = [_row("customer")]
        self.presence_reads = 0
        self.builds = 0
        self.presence_error: Exception | None = None
        self.build_error: Exception | None = None
        self.gate: asyncio.Event | None = None
        self.started: asyncio.Event | None = None
        self.caps: list[int] = []
        self.states: list[dict[str, Any]] = []
        self.state_reads = 0
        monkeypatch.setattr(store, "any_vocabulary", self._any)
        monkeypatch.setattr(store, "read_vocabulary", self._read)
        monkeypatch.setattr(refs_store, "delivery_states", self._states)
        monkeypatch.setattr(
            voc, "repositories_by_id", lambda org: {REPO: Repository(REPO, "acme/billing", "cns")}
        )

    async def _any(self, org: str, namespace: str) -> bool:
        self.presence_reads += 1
        if self.presence_error is not None:
            raise self.presence_error
        return self.present

    async def _read(self, org: str, namespace: str, *, chars: int, cap: int) -> list[Any]:
        self.builds += 1
        self.caps.append(cap)
        if self.started is not None:
            self.started.set()
        if self.gate is not None:
            await self.gate.wait()
        if self.build_error is not None:
            raise self.build_error
        return [{**r, "total": len(self.rows)} for r in self.rows[:cap]]

    async def _states(self, org: str, namespace: str) -> list[dict[str, Any]]:
        self.state_reads += 1
        return self.states


@pytest.fixture
def reads(monkeypatch: pytest.MonkeyPatch) -> Store:
    return Store(monkeypatch)


@pytest.fixture
def counted(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[tuple[str, str]]]:
    seen: list[tuple[str, str]] = []
    monkeypatch.setattr(voc.metrics, "record_vocabulary_read", lambda r, o: seen.append((r, o)))
    yield seen


def _load(org: str = ORG, ns: str = NS) -> CompiledVocabulary | None:
    return asyncio.run(voc.load_vocabulary(org, ns))


def test_a_namespace_without_vocabulary_costs_one_cached_presence_read(
    reads: Store, counted: list[tuple[str, str]]
) -> None:
    reads.present = False
    assert _load() is None and _load() is None
    assert (reads.presence_reads, reads.builds) == (1, 0)
    assert counted == [("presence", "miss"), ("presence", "hit")]


def test_a_failed_presence_read_is_quiet_counted_and_kept_for_ten_seconds(
    reads: Store, counted: list[tuple[str, str]]
) -> None:
    reads.presence_error = RuntimeError("ClickHouse is down")
    assert asyncio.run(voc.has_vocabulary(ORG, NS)) is None
    assert asyncio.run(voc.has_vocabulary(ORG, NS)) is None
    assert reads.presence_reads == 1
    assert ("presence", "failed") in counted
    key = (ORG, NS)
    assert voc._present._items[key].expires - voc._present._items[key].used_at <= 10.0
    with pytest.raises(voc.VocabularyUnread) as unread:
        _load()
    assert unread.value.extra["reason"] == "vocabulary_unread" and reads.builds == 0


def test_a_build_is_kept_for_its_generation_and_a_register_of_the_namespace_rebuilds(
    reads: Store, counted: list[tuple[str, str]]
) -> None:
    first = _load()
    assert first is not None and _load() is first
    assert reads.builds == 1 and ("build", "hit") in counted
    # a register in another namespace moves nothing here
    voc.forget(ORG, "other")
    assert _load() is first and reads.builds == 1
    voc.forget(ORG, NS)
    second = _load()
    assert second is not None and second is not first and second.stamp != first.stamp
    assert reads.builds == 2 and reads.presence_reads == 2


def test_a_register_drops_the_namespaces_vocabulary_through_the_ontology_forget(
    reads: Store,
) -> None:
    gen = voc.generation(ORG, NS)
    namespace_ontology._forget(ORG, NS)
    assert voc.generation(ORG, NS) != gen


def test_the_generation_is_stable_while_held_and_moved_only_by_its_own_forget() -> None:
    a = voc.generation(ORG, "a")
    b = voc.generation(ORG, "b")
    assert voc.generation(ORG, "a") == a
    voc.forget(ORG, "b")
    assert voc.generation(ORG, "a") == a
    assert voc.generation(ORG, "b") not in (a, b)


def test_a_bound_that_dropped_a_key_still_lets_its_forget_void_a_build(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(voc._generations, "_maxsize", 1)
    a = voc.generation(ORG, "a")
    voc.generation(ORG, "b")  # drops a's key
    voc.forget(ORG, "a")
    assert voc.generation(ORG, "a") != a


def _racing(reads: Store, during: Any) -> CompiledVocabulary | None:
    """A load whose build read runs `during` before it answers."""
    reads.gate = asyncio.Event()

    async def go() -> CompiledVocabulary | None:
        reads.started = asyncio.Event()
        load = asyncio.create_task(voc.load_vocabulary(ORG, NS))
        await reads.started.wait()
        during()
        assert reads.gate is not None
        reads.gate.set()
        return await load

    return asyncio.run(go())


def test_a_build_that_raced_a_register_of_its_namespace_is_not_kept(
    reads: Store, counted: list[tuple[str, str]]
) -> None:
    assert _racing(reads, lambda: voc.forget(ORG, NS)) is not None
    reads.gate = None
    assert voc.cached(ORG, NS) is None
    assert ("build", "stale") in counted
    _load()
    assert reads.builds == 2


def test_a_build_that_raced_a_register_of_another_namespace_is_kept(reads: Store) -> None:
    built = _racing(reads, lambda: voc.forget(ORG, "other"))
    assert built is not None and voc.cached(ORG, NS) is built


def test_a_presence_answer_that_raced_a_register_is_not_used(
    reads: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    reads.present = False
    answer = asyncio.Event()

    async def slow(org: str, namespace: str) -> bool:
        reads.presence_reads += 1
        await answer.wait()
        return False

    monkeypatch.setattr(store, "any_vocabulary", slow)

    async def go() -> None:
        read = asyncio.create_task(voc.has_vocabulary(ORG, NS))
        await asyncio.sleep(0)
        voc.forget(ORG, NS)  # a register whose entry now has notes
        answer.set()
        assert await read is False
        monkeypatch.setattr(store, "any_vocabulary", reads._any)
        reads.present = True
        assert await voc.has_vocabulary(ORG, NS) is True

    asyncio.run(go())


def test_the_vocabulary_cache_is_put_without_the_cache_wide_generation(
    reads: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    puts: list[dict[str, Any]] = []
    real = voc._vocabulary_cache.put

    def put(key: Any, value: Any, **kwargs: Any) -> None:
        puts.append(kwargs)
        real(key, value, **kwargs)

    monkeypatch.setattr(voc._vocabulary_cache, "put", put)
    _load()
    assert len(puts) == 1 and "generation" not in puts[0]


def test_twenty_loads_of_one_key_run_one_build_and_a_cancelled_waiter_cancels_none(
    reads: Store,
) -> None:
    reads.gate = asyncio.Event()

    async def go() -> list[Any]:
        loads = [asyncio.create_task(voc.load_vocabulary(ORG, NS)) for _ in range(20)]
        impatient = asyncio.create_task(asyncio.wait_for(voc.load_vocabulary(ORG, NS), 0.01))
        with pytest.raises(TimeoutError):
            await impatient
        assert reads.gate is not None
        reads.gate.set()
        return await asyncio.gather(*loads)

    built = asyncio.run(go())
    assert reads.builds == 1
    assert all(v is built[0] and v is not None for v in built)


def test_a_failed_build_raises_unread_and_serves_none_for_ten_seconds(
    reads: Store, counted: list[tuple[str, str]]
) -> None:
    reads.build_error = RuntimeError("read timed out")
    for _ in range(2):
        with pytest.raises(voc.VocabularyUnread):
            _load()
    assert reads.builds == 1 and ("build", "failed") in counted
    # a register moves the generation: the next load builds again
    voc.forget(ORG, NS)
    reads.build_error = None
    assert _load() is not None and reads.builds == 2


def test_an_unread_repository_registry_fails_the_build(
    reads: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    reads.rows = [_row("customer", code_refs=[f"{REPO}:models/customer.py"])]

    def unread(org: str) -> Any:
        raise RegistryUnread("the registry was not read")

    monkeypatch.setattr(voc, "repositories_by_id", unread)
    with pytest.raises(voc.VocabularyUnread):
        _load()


def test_an_org_with_no_repository_compiles_and_a_namespace_without_refs_reads_no_registry(
    reads: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unread(org: str) -> Any:
        raise AssertionError("no ref: the registry is not read")

    monkeypatch.setattr(voc, "repositories_by_id", unread)
    assert _load() is not None
    voc.forget(ORG, NS)
    reads.rows = [_row("customer", code_refs=[f"{REPO}:models/customer.py"])]
    monkeypatch.setattr(voc, "repositories_by_id", lambda org: {})
    built = _load()
    assert built is not None and built.entries[0].refs[0].repo_name == ""


def test_a_build_takes_each_refs_place_and_state_from_its_live_row(reads: Store) -> None:
    """Fails when a build reads no ref state, so a changed ref is never marked, or reads
    them for a namespace whose entries store no ref."""
    assert _load() is not None and reads.state_reads == 0
    voc.forget(ORG, NS)
    declared = f"{REPO}:models/customer.py#Customer"
    reads.rows = [_row("customer", code_refs=[declared, f"{REPO}:models/plan.py"])]
    reads.states = [
        {
            "kind": "entity_type",
            "name": "customer",
            "declared": declared,
            "path": "models/accounts.py",
            "qualified_name": "Customer",
            "shown_state": "changed",
            "change_kind": "signature",
            "confirmed_at": None,
        }
    ]
    v = _load()
    assert v is not None and reads.state_reads == 1
    moved, waiting = v.entries[0].refs
    assert (moved.path, moved.declared_path, moved.shown_state, moved.change_kind) == (
        "models/accounts.py",
        "models/customer.py",
        "changed",
        "signature",
    )
    assert waiting.shown_state == "pending" and v.stale_count == 1


def test_none_only_when_nothing_compiles(reads: Store) -> None:
    # the presence read admits an older version of an entry; the build compiles nothing
    reads.rows = []
    assert _load() is None
    assert reads.builds == 1 and _load() is None and reads.builds == 1


def test_the_entry_cap_reads_one_page_and_counts_the_rest(
    reads: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "vocabulary_entries_max", 100)
    reads.rows = [_row(f"term{i:03}") for i in range(130)]
    built = _load()
    assert reads.caps == [100]
    assert built is not None and len(built.entries) == 100 and built.capped == 30
    assert built.last_id == "entity_type/term099"


def test_a_large_compile_runs_in_a_thread(reads: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    threads: list[Any] = []
    real = asyncio.to_thread

    async def to_thread(fn: Any, *args: Any, **kwargs: Any) -> Any:
        threads.append(fn)
        return await real(fn, *args, **kwargs)

    monkeypatch.setattr(voc.asyncio, "to_thread", to_thread)
    reads.rows = [_row(f"t{i}") for i in range(10)]
    _load()
    assert threads == []
    voc.forget(ORG, NS)
    reads.rows = [_row(f"t{i:04}") for i in range(501)]
    _load()
    assert threads == [voc.compile_vocabulary]


def test_a_text_longer_than_a_prompt_is_matched_in_a_thread_up_to_its_bound(
    reads: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    threads: list[Any] = []
    real = asyncio.to_thread

    async def to_thread(fn: Any, *args: Any, **kwargs: Any) -> Any:
        threads.append(args[0])
        return await real(fn, *args, **kwargs)

    monkeypatch.setattr(voc.asyncio, "to_thread", to_thread)
    v = _load()
    assert v is not None
    prompt = "which customer pays"
    found = asyncio.run(voc.find_matches(v, prompt, limit=5))
    assert [v.entries[m.entry].id for m in found] == ["entity_type/customer"] and threads == []
    # a pasted log: matched off the loop, read up to MATCH_TEXT_CHARS less the word the
    # cut splits
    log = "x " * 9_998 + "ab customer row"
    assert log[MATCH_TEXT_CHARS - 1 : MATCH_TEXT_CHARS + 1] == "cu"
    assert asyncio.run(voc.find_matches(v, log, limit=5)) == []
    assert threads == [log[: MATCH_TEXT_CHARS - 1]]
    found = asyncio.run(voc.find_matches(v, "y " * 2_000 + "customer", limit=5))
    assert len(found) == 1 and len(threads) == 2


def _weighing(n_bytes: int) -> CompiledVocabulary:
    v = compile_vocabulary([_row("x")], (), repo_names={}, entries_max=10)
    assert v is not None
    from dataclasses import replace

    return replace(v, weight=n_bytes)


def test_the_cache_drops_the_least_recently_used_past_its_byte_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "vocabulary_cache_bytes", 8 << 20)
    monkeypatch.setattr(voc._vocabulary_cache, "maxweight", 0)
    cache = voc._cache()
    assert cache.maxweight == 8 << 20  # the bound read at first use
    for ns in ("a", "b", "c"):
        cache.put((ORG, ns), (0, 0.0, _weighing(4_000_000)))
    assert (ORG, "a") not in cache and (ORG, "b") in cache and (ORG, "c") in cache
    cache.put((ORG, "big"), (0, 0.0, _weighing(12_000_000)))
    assert [k for k in ((ORG, n) for n in ("a", "b", "c", "big")) if k in cache] == [(ORG, "big")]


def test_the_manifest_is_rendered_once_per_build_and_reader(
    reads: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    renders: list[Any] = []
    real = render.manifest

    def counted_manifest(v: Any, view: Any, **kwargs: Any) -> Any:
        renders.append(view)
        return real(v, view, **kwargs)

    monkeypatch.setattr(voc.render, "manifest", counted_manifest)
    v = _load()
    assert v is not None
    reader = render.ReaderView(frozenset({REPO}), admin=False)
    other = render.ReaderView(frozenset(), admin=False)

    async def go() -> None:
        first = await voc.manifest_for(ORG, NS, v, reader)
        assert await voc.manifest_for(ORG, NS, v, reader) is first
        await voc.manifest_for(ORG, NS, v, other)

    asyncio.run(go())
    assert renders == [reader, other]


def test_an_unverifiable_admin_check_reads_as_not_an_admin(
    reads: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked: list[dict[str, Any]] = []

    async def row_in_scope(org: str, ns: str, role: Any, **kwargs: Any) -> bool:
        asked.append(kwargs)
        return False

    monkeypatch.setattr(voc.authz, "row_in_scope", row_in_scope)

    async def readable(org: str, ids: Any) -> frozenset[str]:
        return frozenset(ids)

    monkeypatch.setattr(voc, "readable_repo_ids", readable)
    reads.rows = [_row("customer", code_refs=[f"{REPO}:a.py"])]
    v = _load()
    assert v is not None
    view = asyncio.run(voc.reader_view(ORG, NS, v))
    # no stale ref: no admin check at all
    assert view == render.ReaderView(frozenset({REPO}), admin=False) and asked == []
    stale = compile_vocabulary(
        reads.rows,
        [
            {
                "kind": "entity_type",
                "name": "customer",
                "declared": f"{REPO}:a.py",
                "shown_state": "missing",
            }
        ],
        repo_names={},
        entries_max=10,
    )
    assert stale is not None and stale.stale_count == 1
    view = asyncio.run(voc.reader_view(ORG, NS, stale))
    assert view.admin is False and asked == [{"hides_answer": False}]


def test_section_tokens_follow_the_setting(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "vocabulary_section_tokens", 250)
    assert (voc.section_tokens("startup"), voc.section_tokens("task")) == (100, 250)
    # a pack never sizes a section under 80 tokens, so neither does try or the manifest
    monkeypatch.setattr(settings, "vocabulary_section_tokens", 50)
    assert (voc.section_tokens("startup"), voc.section_tokens("task")) == (80, 80)
    monkeypatch.setattr(settings, "vocabulary_section_tokens", 0)
    assert (voc.section_tokens("startup"), voc.section_tokens("task")) == (0, 0)


class _Recording:
    """A ClickHouse client that keeps each statement and answers nothing."""

    def __init__(self) -> None:
        self.sql: list[tuple[str, dict[str, Any]]] = []

    async def query_one(self, sql: str, *, params: dict[str, Any]) -> None:
        self.sql.append((sql, params))

    async def query_all(self, sql: str, *, params: dict[str, Any]) -> list[Any]:
        self.sql.append((sql, params))
        return []


def test_the_presence_read_is_one_key_prefix_row_without_final() -> None:
    client = _Recording()
    assert asyncio.run(store.any_vocabulary(ORG, NS, ch=client)) is False  # type: ignore[arg-type]
    ((sql, params),) = client.sql
    assert "FINAL" not in sql and sql.rstrip().endswith("LIMIT 1")
    assert "WHERE org = {org:String} AND namespace = {ns:String}" in sql
    assert "status = 'accepted' AND (usage_notes != '' OR notEmpty(code_refs))" in sql
    assert params == {"org": ORG, "ns": NS}


def test_the_build_read_is_final_and_cut_at_the_cap() -> None:
    client = _Recording()
    asyncio.run(store.read_vocabulary(ORG, NS, chars=640, cap=5_000, ch=client))  # type: ignore[arg-type]
    ((sql, params),) = client.sql
    assert "FINAL" in sql and "ORDER BY kind, name LIMIT {cap:UInt32}" in sql
    assert "count() OVER () AS total" in sql
    assert params == {"org": ORG, "ns": NS, "chars": 640, "cap": 5_000}
