"""Namespace categories: a registration takes the category's lease and a version
above the row it replaces, a guarded one is refused when the category it read is
no longer the live one, and namespace.search_categories answers nearest first.

`loom.categories` is a ReplacingMergeTree on `version` keyed by `(org,
namespace, name)`, so the highest version of a name is the live category
whichever host wrote it.
"""

from __future__ import annotations

import asyncio
import hashlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest
from pydantic import ValidationError as WireValidationError

from server.core.ch import sequential_reads_var
from server.core.errors import OverloadedError, PreconditionFailedError
from server.identity.api.models_namespace_catalog import (
    NamespaceRegisterCategoryInput,
    NamespaceSearchCategoriesInput,
)
from server.identity.app import namespace_catalog as catalog
from tests.unit.ch_fake import RecordingCH

# ClickHouse's clock in the fake, in nanoseconds.
_CLOCK = 1_700_000_000_000_000_000
_HOUR = 3_600_000_000_000


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


class _Embedder:
    model_name = "fake-embed"
    dim = 3

    def __init__(self) -> None:
        self.texts: list[str] = []  # documents: what a register stores
        self.queries: list[str] = []  # what a search embeds

    async def embed_many(self, texts: list[str]) -> list[list[float]]:
        self.texts.extend(texts)
        return [[0.1, 0.2, 0.3] for _ in texts]

    async def embed(self, text: str) -> list[float]:
        self.queries.append(text)
        return [0.1, 0.2, 0.3]


class _CH:
    """`loom.categories` as a register reads it: the live category is the highest version
    of a name unless that row is tombstoned, and the version statement answers the later
    of the clock and one past the name's highest version."""

    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self.inserted: list[dict[str, Any]] = []
        self.rows = rows or []
        self.params: dict[str, Any] = {}
        self.stored: list[dict[str, Any]] = []
        self.live_reads: list[str] = []
        self.version_reads = 0
        self.sequential: list[bool] = []

    def _of(self, org: Any, namespace: Any, name: Any) -> list[dict[str, Any]]:
        key = (org, namespace, name)
        return [r for r in self.stored if (r["org"], r["namespace"], r["name"]) == key]

    async def insert(self, table: str, rows: list[dict[str, Any]], **_k: Any) -> None:
        assert table == "loom.categories"
        self.inserted.extend(rows)
        self.stored.extend(rows)

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        self.params = dict(params or {})
        return self.rows

    async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        p = dict(params or {})
        self.sequential.append(sequential_reads_var.get())
        if "max(version)" in sql:
            assert "FROM loom.categories WHERE org = " in sql
            self.version_reads += 1
            versions = [int(r["version"]) for r in self._of(p["k0"], p["k1"], p["k2"])]
            return {"v": max(_CLOCK, max(versions, default=0) + 1)}
        assert "FROM loom.categories FINAL" in sql and "LIMIT 1" in sql
        self.live_reads.append(sql)
        rows = self._of(p["org"], p["ns"], p["name"])
        head = max(rows, key=lambda r: int(r["version"]), default=None)
        if head is None or head["tombstoned_at"] is not None:
            return None
        return {k: head[k] for k in ("category_id", "description", "summary", "embedding_dim")}


def _stored(
    description: str = "invoices", summary: str = "how we bill", **kw: Any
) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": "n",
        "category_id": "live-id",
        "name": "billing",
        "description": description,
        "summary": summary,
        "embedding_dim": 3,
        "version": _CLOCK - _HOUR,
        "tombstoned_at": None,
        **kw,
    }


def _register(**kw: Any) -> Any:
    body = NamespaceRegisterCategoryInput(org="o", namespace="n", name="billing", **kw)
    return asyncio.run(catalog.handle_namespace_register_category(body))


@pytest.fixture
def embedder(monkeypatch: pytest.MonkeyPatch) -> _Embedder:
    fake = _Embedder()
    monkeypatch.setattr("server.embedding.get_embedder", lambda: fake)
    return fake


@pytest.fixture
def leased(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The lease names taken, each obtained at once."""
    taken: list[str] = []

    @asynccontextmanager
    async def _held(name: str, **k: Any) -> AsyncIterator[bool]:
        assert k == {"ttl_s": 30, "wait_s": 5.0}
        taken.append(name)
        yield True

    monkeypatch.setattr(catalog.leases, "holding", _held)
    return taken


@pytest.fixture
def ch(monkeypatch: pytest.MonkeyPatch, embedder: _Embedder, leased: list[str]) -> _CH:
    fake = _CH(
        rows=[
            {
                "category_id": "c1",
                "name": "billing",
                "description": "invoices",
                "summary_excerpt": "how we bill",
                "distance": 0.25,
            }
        ]
    )
    monkeypatch.setattr(catalog, "get_client", lambda: fake)
    return fake


def test_a_registration_outranks_an_imported_row(ch: _CH, embedder: _Embedder) -> None:
    imported_version = _CLOCK + _HOUR
    ch.stored.append(_stored(version=imported_version))
    out = _register()
    (row,) = ch.inserted
    assert row["version"] > imported_version, "the later write must win under FINAL"
    assert row["embedding_dim"] == 3 and row["embedding_model"] == "fake-embed"
    assert out.written is True and out.embedded is True
    # Stored and searched with a query's vector: a document, never a query.
    assert embedder.texts == ["billing"] and embedder.queries == []


def test_absent_refuses_a_registered_name_and_echoes_no_stored_text(ch: _CH) -> None:
    ch.stored.append(_stored("stored description text", "stored summary text"))
    with pytest.raises(PreconditionFailedError) as refused:
        _register(description="mine", if_match_sha256="absent")
    e = refused.value
    assert (e.status_code, e.code) == (409, "PRECONDITION_FAILED")
    assert e.message == "category 'billing' is already registered; read the categories again"
    detail = str(e.to_detail())
    assert "stored description text" not in detail and "stored summary text" not in detail
    assert e.to_detail()["current_sha256"] == "", "a refusal hands back no live hash"
    assert ch.inserted == []


def test_a_hash_of_another_description_is_refused(ch: _CH) -> None:
    ch.stored.append(_stored("invoices and refunds"))
    with pytest.raises(PreconditionFailedError) as refused:
        _register(description="mine", if_match_sha256=_sha("invoices"))
    assert refused.value.message == (
        "category 'billing' changed since it was read; read the categories again"
    )
    detail = refused.value.to_detail()
    assert "refunds" not in str(detail) and detail["current_sha256"] == ""
    assert ch.inserted == []


def test_a_hash_on_a_name_never_registered_is_refused(ch: _CH) -> None:
    with pytest.raises(PreconditionFailedError) as refused:
        _register(description="mine", if_match_sha256=_sha("invoices"))
    assert refused.value.message == (
        "category 'billing' is not registered; send if_match_sha256 'absent' to create it"
    )
    assert ch.inserted == []


def test_a_hash_of_the_live_description_replaces_the_category(ch: _CH) -> None:
    ch.stored.append(_stored("invoices"))
    out = _register(description="invoices and refunds", if_match_sha256=_sha("invoices"))
    (row,) = ch.inserted
    assert row["description"] == "invoices and refunds" and row["version"] == _CLOCK
    assert out.written is True and out.category_id == row["category_id"]
    assert len(ch.live_reads) == 2, "checked before the embedding and again under the lease"
    assert all(ch.sequential), "every read sees a row another replica just wrote"


@pytest.mark.parametrize("value", ["A" * 64, "a" * 63, "present", "ABSENT", " absent"])
def test_a_malformed_precondition_is_a_422(value: str) -> None:
    from server.operations.registry import OPERATIONS_BY_NAME

    model = OPERATIONS_BY_NAME["namespace.register_category"].input_model
    with pytest.raises(WireValidationError):
        model(org="o", namespace="n", name="billing", if_match_sha256=value)
    for accepted in ("", "absent", "a" * 64):
        model(org="o", namespace="n", name="billing", if_match_sha256=accepted)


def test_a_guarded_register_equal_to_the_live_category_writes_nothing_and_embeds_nothing(
    ch: _CH, embedder: _Embedder, leased: list[str]
) -> None:
    ch.stored.append(_stored("invoices", "how we bill", embedding_dim=0))
    out = _register(
        description="invoices", summary="how we bill", if_match_sha256=_sha("something else")
    )
    assert (out.written, out.category_id, out.embedded) == (False, "live-id", False)
    assert ch.inserted == [] and embedder.texts == [] and leased == []


def test_a_no_write_answer_states_the_category_live_at_a_moment_inside_the_call(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a no-write answer takes more than one read, reads without sequential
    consistency, or writes over a replacement that landed after the read."""
    ch.stored.append(_stored("invoices", "how we bill"))
    read = ch.query_one

    async def _replaced_after_the_read(sql: str, params: Any = None) -> Any:
        row = await read(sql, params)
        ch.stored.append(_stored("theirs", version=_CLOCK))
        return row

    monkeypatch.setattr(ch, "query_one", _replaced_after_the_read)
    out = _register(description="invoices", summary="how we bill", if_match_sha256="absent")
    assert (out.written, out.category_id) == (False, "live-id")
    assert ch.sequential == [True] and len(ch.live_reads) == 1
    assert ch.inserted == [], "the replacement stays the live category"


def test_absent_with_equal_content_answers_written_false(ch: _CH) -> None:
    ch.stored.append(_stored("invoices", "how we bill"))
    out = _register(description="invoices", summary="how we bill", if_match_sha256="absent")
    assert (out.written, out.category_id, out.embedded) == (False, "live-id", True)
    assert ch.inserted == []
    # The summary is the call's own input: another one is not the same content.
    with pytest.raises(PreconditionFailedError):
        _register(description="invoices", summary="other", if_match_sha256="absent")


def test_a_refused_register_calls_no_embedder(
    ch: _CH, embedder: _Embedder, leased: list[str]
) -> None:
    ch.stored.append(_stored())
    with pytest.raises(PreconditionFailedError):
        _register(description="mine", if_match_sha256="absent")
    assert embedder.texts == [] and leased == []


def test_a_tombstoned_name_reads_as_absent(ch: _CH) -> None:
    ch.stored.append(_stored(tombstoned_at="2020-01-01 00:00:00"))
    out = _register(description="mine", if_match_sha256="absent")
    assert out.written is True and len(ch.inserted) == 1
    assert ch.live_reads and all("tombstoned_at IS NULL" in sql for sql in ch.live_reads)


def test_an_unguarded_register_takes_the_lease_and_reads_no_category(
    ch: _CH, leased: list[str]
) -> None:
    ch.stored.append(_stored())
    out = _register(description="mine")
    assert leased == ['namespace-category:["o", "n", "billing"]']
    assert ch.live_reads == [], "an unguarded register reads only the version"
    assert ch.version_reads == 1
    assert out.written is True and ch.inserted[0]["description"] == "mine"


def test_an_answer_that_omits_written_does_not_read_as_a_checked_write() -> None:
    """A server that does not check `if_match_sha256` answers without `written`. Fails
    when the wire model gives that answer a value: a generated client then decodes it as
    the answer of a checked write."""
    from server.operations.registry import OPERATIONS_BY_NAME

    model = OPERATIONS_BY_NAME["namespace.register_category"].output_model
    unchecked = model.model_validate({"category_id": "c", "embedded": True})
    assert unchecked.written is None
    assert model.model_json_schema()["properties"]["written"]["default"] is None


@pytest.mark.parametrize(
    ("live", "guard", "written"),
    [
        (None, "", True),
        ("invoices", "", True),
        (None, "absent", True),
        ("invoices", _sha("invoices"), True),
        ("mine", "absent", False),
        ("mine", _sha("another"), False),
    ],
    ids=["create", "replace", "absent", "hash", "absent-same-text", "hash-same-text"],
)
def test_every_answer_of_this_build_says_whether_it_wrote(
    ch: _CH, live: str | None, guard: str, written: bool
) -> None:
    if live is not None:
        ch.stored.append(_stored(live, ""))
    out = _register(description="mine", if_match_sha256=guard)
    assert out.written is written
    assert out.model_dump(mode="json")["written"] is written
    assert len(ch.inserted) == int(written)


def test_a_guarded_register_lands_over_a_head_stamped_ahead_of_the_clock(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The writing host's clock is far behind as well: it stamps nothing.
    monkeypatch.setattr("time.time_ns", lambda: 1)
    ahead = _CLOCK + _HOUR
    ch.stored.append(_stored("invoices", version=ahead))
    _register(description="invoices and refunds", if_match_sha256=_sha("invoices"))
    (row,) = ch.inserted
    assert row["version"] > ahead, "a row at or below the head is never the live one"


def test_a_category_registered_during_the_embedding_is_refused_under_the_lease(
    ch: _CH, embedder: _Embedder, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _embed_while_another_registers(texts: list[str]) -> list[list[float]]:
        ch.stored.append(_stored("theirs"))
        return [[0.1, 0.2, 0.3]]

    monkeypatch.setattr(embedder, "embed_many", _embed_while_another_registers)
    with pytest.raises(PreconditionFailedError):
        _register(description="mine", if_match_sha256="absent")
    assert ch.inserted == [] and len(ch.live_reads) == 2


def test_a_lease_that_is_not_obtained_answers_overloaded_and_writes_nothing(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    @asynccontextmanager
    async def _taken(name: str, **k: Any) -> AsyncIterator[bool]:
        yield False

    monkeypatch.setattr(catalog.leases, "holding", _taken)
    for guard in ("", "absent"):
        with pytest.raises(OverloadedError) as busy:
            _register(description="mine", if_match_sha256=guard)
        assert busy.value.status_code == 503
        assert "another registration of this category is being saved" in busy.value.message
    assert ch.inserted == [] and ch.version_reads == 0


def test_a_lease_store_that_cannot_answer_writes_nothing(
    ch: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core.leases import LeaseUnavailable

    @asynccontextmanager
    async def _down(name: str, **k: Any) -> AsyncIterator[bool]:
        raise LeaseUnavailable("the lease store did not answer")
        yield True

    monkeypatch.setattr(catalog.leases, "holding", _down)
    for guard in ("", "absent"):
        with pytest.raises(LeaseUnavailable):
            _register(description="mine", if_match_sha256=guard)
    assert ch.inserted == []


def test_a_live_read_that_fails_writes_nothing(
    ch: _CH, embedder: _Embedder, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _unreadable(sql: str, params: Any = None) -> Any:
        raise RuntimeError("no answer")

    monkeypatch.setattr(ch, "query_one", _unreadable)
    with pytest.raises(RuntimeError):
        _register(description="mine", if_match_sha256="absent")
    assert ch.inserted == [] and embedder.texts == []


@pytest.mark.parametrize("first", ["a", "b"])
@pytest.mark.parametrize("same_text", [False, True], ids=["other-text", "same-text"])
def test_two_guarded_registers_of_one_name_write_once(
    ch: _CH, embedder: _Embedder, monkeypatch: pytest.MonkeyPatch, first: str, same_text: bool
) -> None:
    """Both callers find no category and embed; `first` then takes the lease, and the other
    reads again under it: refused, or `written: false` when it sent the same text. Fails
    when both write or when two rows of the name share a version."""
    second = "b" if first == "a" else "a"

    async def _race() -> dict[str, Any]:
        lock = asyncio.Lock()
        both_read = asyncio.Barrier(2)
        first_left = asyncio.Event()

        @asynccontextmanager
        async def _exclusive(name: str, **k: Any) -> AsyncIterator[bool]:
            async with lock:
                yield True

        async def _embed(texts: list[str]) -> list[list[float]]:
            # Each caller's first read has found no category; the second caller stays
            # here until the first has left the lease.
            await both_read.wait()
            task = asyncio.current_task()
            if task is not None and task.get_name() == second:
                await first_left.wait()
            return [[0.1, 0.2, 0.3]]

        monkeypatch.setattr(catalog.leases, "holding", _exclusive)
        monkeypatch.setattr(embedder, "embed_many", _embed)

        async def _call(who: str) -> Any:
            body = NamespaceRegisterCategoryInput(
                org="o",
                namespace="n",
                name="billing",
                description="shared" if same_text else f"by {who}",
                if_match_sha256="absent",
            )
            try:
                return await catalog.handle_namespace_register_category(body)
            except PreconditionFailedError as e:
                return e
            finally:
                if who == first:
                    first_left.set()

        tasks = {who: asyncio.create_task(_call(who), name=who) for who in ("a", "b")}
        return {who: await task for who, task in tasks.items()}

    answers = asyncio.run(_race())
    assert answers[first].written is True
    if same_text:
        assert answers[second].written is False
        assert answers[second].category_id == answers[first].category_id
    else:
        assert isinstance(answers[second], PreconditionFailedError)
    (row,) = ch.inserted
    assert row["description"] == ("shared" if same_text else f"by {first}")
    assert len(ch.live_reads) == 4, "each caller reads before its embedding and under the lease"


def test_search_categories_answers_nearest_first_with_a_similarity(ch: _CH) -> None:
    from server.operations.registry import OPERATIONS_BY_NAME

    op = OPERATIONS_BY_NAME["namespace.search_categories"]
    assert op.handler is catalog.handle_namespace_search_categories
    out = asyncio.run(
        catalog.handle_namespace_search_categories(
            NamespaceSearchCategoriesInput(org="o", namespace="n", query="bills", top_k=3)
        )
    )
    (hit,) = out.results
    assert hit.name == "billing" and hit.similarity == pytest.approx(0.75)
    assert ch.params["top_k"] == 3 and ch.params["q"] == [0.1, 0.2, 0.3]


@pytest.mark.parametrize(
    ("predicate", "parameter", "expected"),
    [
        ("embedding_model = {model:String}", "model", "fake-embed"),
        ("embedding_dim = {dim:UInt32}", "dim", 3),
    ],
    ids=["same-model", "query-vector-length"],
)
def test_search_categories_filters_the_query_embedding_space(
    monkeypatch: pytest.MonkeyPatch, predicate: str, parameter: str, expected: str | int
) -> None:
    ch = RecordingCH().on("FROM loom.categories FINAL", [])
    monkeypatch.setattr(catalog, "get_client", lambda: ch)
    monkeypatch.setattr("server.embedding.get_embedder", lambda: _Embedder())

    out = asyncio.run(
        catalog.handle_namespace_search_categories(
            NamespaceSearchCategoriesInput(org="o", namespace="n", query="bills")
        )
    )

    (statement,) = ch.calls
    where = statement.sql.split("WHERE", 1)[1].split("ORDER BY", 1)[0]
    assert predicate in where
    assert statement.params[parameter] == expected
    assert statement.params["q"] == [0.1, 0.2, 0.3]
    assert statement.params["org"] == "o" and statement.params["ns"] == "n"
    assert "embedding_dim > 0" in where and "tombstoned_at IS NULL" in where
    assert out.results == []
