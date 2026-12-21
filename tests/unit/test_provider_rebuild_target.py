"""Explicit rebuild clients bypass serving caches and await all raw requests."""

import asyncio
from unittest.mock import AsyncMock, Mock

import pytest

from server.embedding.fake import FakeNGramEmbedder
from server.insights.app import provider_rebuild_target as target


@pytest.mark.asyncio
async def test_raw_target_preserves_input_order_and_never_uses_cached_embed(monkeypatch):
    raw = AsyncMock(side_effect=lambda text: [float(len(text)), 1.0])
    client = Mock(_embed_one_raw=raw)
    factory = Mock(return_value=client)
    monkeypatch.setattr(target, "OpenAIEmbedder", factory)
    monkeypatch.setattr(target, "environment_provider_key", lambda _: "environment-key")
    instance = target.rebuild_target(("openai", "model", 2, "", False), None)
    assert await instance.embed_many(["a", "bb"]) == [[1.0, 1.0], [2.0, 1.0]]
    factory.assert_called_once_with(model="model", dim=2, api_key="environment-key")
    client.embed.assert_not_called()
    client.embed_many.assert_not_called()


@pytest.mark.parametrize(
    ("provider", "url", "root"),
    [
        ("compatible", "http://emb.internal:8080/v1", "http://emb.internal:8080/v1"),
        # An environment reset carries the deployment's root whatever its provider; only
        # a compatible target posts to it.
        ("fake", "http://emb.internal:8080/v1", ""),
    ],
)
def test_the_target_names_the_root_it_posts_to(provider, url, root):
    """The batch rule reads it: the settings name a switch's root only once it serves."""
    assert target.rebuild_target((provider, "model", 2, url, False), None).root == root


@pytest.mark.asyncio
async def test_failed_raw_batch_cancels_and_awaits_siblings():
    finished = asyncio.Event()

    async def fetch(text):
        if text == "bad":
            await asyncio.sleep(0)
            raise ValueError("provider failed")
        try:
            await asyncio.Event().wait()
        finally:
            finished.set()

    instance = target.RebuildEmbedder("model", 2, fetch, fetch, FakeNGramEmbedder(dim=2))
    with pytest.raises(ExceptionGroup):
        await instance.embed_many(["good", "bad"])
    assert finished.is_set()


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["deferred", "identity", "switch"])
async def test_a_raw_identity_hold_drains_its_siblings_and_keeps_its_type(kind):
    from server.core.errors import ModelCallDeferred
    from server.llm.customer import SwitchUnread
    from server.llm.identity import IdentityUnread

    error = {
        "deferred": ModelCallDeferred("wait", hold_s=600, retry_after_s=600),
        "identity": IdentityUnread("directory unavailable"),
        "switch": SwitchUnread("switch unavailable"),
    }[kind]
    started, finished = asyncio.Event(), asyncio.Event()

    async def fetch(text):
        if text == "held":
            await started.wait()
            raise error
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            finished.set()

    with pytest.raises(type(error)) as caught:
        await target.RebuildEmbedder("model", 2, fetch, fetch, FakeNGramEmbedder(dim=2)).embed_many(
            ["sibling", "held"]
        )
    assert caught.value is error
    assert finished.is_set()


@pytest.mark.asyncio
async def test_a_mixed_raw_failure_keeps_the_provider_error():
    from server.core.errors import ModelCallDeferred

    ready = asyncio.Event()
    started = 0

    async def fetch(text):
        nonlocal started
        started += 1
        if started == 2:
            ready.set()
        await ready.wait()
        if text == "held":
            raise ModelCallDeferred("wait", hold_s=600, retry_after_s=600)
        raise ValueError("provider failed")

    with pytest.raises(ExceptionGroup) as caught:
        await target.RebuildEmbedder("model", 2, fetch, fetch, FakeNGramEmbedder(dim=2)).embed_many(
            ["held", "bad"]
        )
    assert caught.value.subgroup(ValueError) is not None


@pytest.mark.asyncio
async def test_cancelling_a_raw_batch_finishes_its_requests():
    started, finished = asyncio.Event(), asyncio.Event()

    async def fetch(text):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            finished.set()

    batch = asyncio.create_task(
        target.RebuildEmbedder("model", 2, fetch, fetch, FakeNGramEmbedder(dim=2)).embed_many(["a"])
    )
    await started.wait()
    batch.cancel()
    with pytest.raises(asyncio.CancelledError):
        await batch
    assert finished.is_set()


@pytest.mark.asyncio
@pytest.mark.parametrize("unread", [False, True])
async def test_nested_raw_holds_keep_the_longest_wait_or_the_unread_switch(unread):
    from server.core.errors import ModelCallDeferred
    from server.llm.customer import SwitchUnread

    short = ModelCallDeferred("wait", hold_s=5, retry_after_s=5)
    long = ModelCallDeferred("wait", hold_s=600, retry_after_s=600)
    switch = SwitchUnread("switch unavailable")
    causes = [long, switch] if unread else [long]

    async def fetch(text):
        raise ExceptionGroup("raw holds", [short, ExceptionGroup("nested", causes)])

    wanted = switch if unread else long
    with pytest.raises(type(wanted)) as caught:
        await target.RebuildEmbedder("model", 2, fetch, fetch, FakeNGramEmbedder(dim=2)).embed_many(
            ["held"]
        )
    assert caught.value is wanted


@pytest.mark.asyncio
async def test_a_local_target_rebuilds_documents_and_queries_each_by_its_own_raw_path(monkeypatch):
    """A switch to a local model rebuilds a stored document as a document, a stored query
    as a query and a search's stored query as a search's, all uncached: a model with a
    query instruction gives it only to the queries, and a model with a query lane cuts a
    search's query to it."""
    calls: list[tuple[str, str]] = []

    class Local:
        max_input_tokens = 512

        def __init__(self, spec):
            assert spec == "local:arctic-m-v2"

        def count_tokens(self, text):
            return len(text.split())

        async def _embed_document_raw(self, text):
            calls.append(("document", text))
            return [1.0, 0.0]

        async def _embed_query_raw(self, text):
            calls.append(("query", text))
            return [0.0, 1.0]

        async def _embed_search_raw(self, text):
            calls.append(("search", text))
            return [0.6, 0.8]

        async def embed(self, text):
            raise AssertionError("the cached query path must not be used")

    monkeypatch.setattr(target, "LocalEmbedder", Local)
    instance = target.rebuild_target(("local", "local:arctic-m-v2", 768, "", False), None)
    assert await instance.embed_many(["a doc"]) == [[1.0, 0.0]]
    assert await instance.embed_queries(["a  query"]) == [[0.0, 1.0]]
    assert await instance.embed_searches(["a  search"]) == [[0.6, 0.8]]
    assert calls == [("document", "a doc"), ("query", "a  query"), ("search", "a  search")]
    assert instance.max_input_tokens == 512 and instance.count_tokens("two words") == 2


@pytest.mark.asyncio
async def test_a_fake_target_rebuilds_a_document_as_its_write_path_stores_it():
    """Fails when the fake target sends documents down `embed`, the query path, which
    normalises whitespace: a write path stores `embed_many`'s raw vector."""
    fake = FakeNGramEmbedder(dim=64)
    instance = target.rebuild_target(("fake", "fake", 64, "", False), None)
    text = "Tabs\tand  double  spaces"
    assert await instance.embed_many([text]) == await fake.embed_many([text])
    assert await instance.embed_queries([text]) == [await fake.embed(text)]
    assert await fake.embed_many([text]) != [await fake.embed(text)]


@pytest.mark.asyncio
async def test_a_hosted_target_gets_a_query_as_its_embed_would(monkeypatch):
    """Bedrock's document and query purposes stay apart; a query is whitespace-normalised
    and cut to the limit, counted on path "query", as a search's embed sends it."""
    from tests.unit.embedder_tokens import count_embed_inputs

    counted = count_embed_inputs(monkeypatch)
    documents = AsyncMock(side_effect=lambda text: [1.0, 0.0])
    queries = AsyncMock(side_effect=lambda text: [0.0, 1.0])

    class Bedrock:
        model_name = "cohere.embed-v4:0"
        max_input_tokens = 5

        def __init__(self, *, model, dim):
            pass

        def count_tokens(self, text):
            return len(text.split())

        _embed_document_raw = documents
        _embed_one_raw = queries

    monkeypatch.setattr(target, "BedrockEmbedder", Bedrock)
    instance = target.rebuild_target(("bedrock", "cohere.embed-v4:0", 2, "", False), None)
    await instance.embed_many(["one  two"])
    await instance.embed_queries(["where   is\nit", " ".join(f"w{i}" for i in range(9))])
    await instance.embed_searches([" ".join(f"w{i}" for i in range(9))])
    documents.assert_awaited_once_with("one  two")
    sent = [call.args[0] for call in queries.await_args_list]
    assert sent[0] == "where is it"
    assert sent[1].startswith("w0") and len(sent[1].split()) <= 5
    assert sent[2] == sent[1], "a search's query is cut as any other"
    assert counted["cut"] == [{"path": "query"}] * 2
