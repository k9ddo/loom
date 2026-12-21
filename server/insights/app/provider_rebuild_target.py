"""Explicit, uncached target clients. Never consult old serving-vector caches."""

import asyncio
from collections.abc import Awaitable, Callable

from server.core.provider_keys import environment_provider_key
from server.core.token_counter import TokenCounter
from server.embedding._provider import fit_query
from server.embedding.bedrock import BedrockEmbedder
from server.embedding.compatible import CompatibleEmbedder
from server.embedding.fake import FakeNGramEmbedder
from server.embedding.gemini import GeminiEmbedder
from server.embedding.local import LocalEmbedder
from server.embedding.normalize import query_text
from server.embedding.openai import OpenAIEmbedder
from server.insights.api.models_provider_setup import ProviderSetupInput
from server.llm import customer
from server.workers.holds import hold_seconds

Fetch = Callable[[str], Awaitable[list[float]]]


def _hold_cause(error: BaseException) -> BaseException:
    if not isinstance(error, BaseExceptionGroup):
        return error
    causes = [_hold_cause(child) for child in error.exceptions]
    for cause in causes:
        if isinstance(cause, customer.SwitchUnread):
            return cause
    return max(causes, key=hold_seconds)


class RebuildEmbedder:
    """Raw provider requests, at most eight concurrently, without cache writes: `document`
    embeds what a write path stores, `query` a query as `embed` cuts it, and `search` a
    search's query as `bounded_embed` cuts it (None: as `query`). Its token count and input
    limit are those of `counter`, the target embedder the fetches belong to. `root` is the
    API root a compatible target posts to, '' for another provider."""

    def __init__(
        self,
        model: str,
        dim: int,
        document: Fetch,
        query: Fetch,
        counter: TokenCounter,
        *,
        search: Fetch | None = None,
        root: str = "",
    ) -> None:
        self.model_name, self.dim, self.root = model, dim, root
        self.document, self.query = document, query
        self.search = query if search is None else search
        self._counter = counter

    @property
    def max_input_tokens(self) -> int | None:
        return self._counter.max_input_tokens

    def count_tokens(self, text: str) -> int:
        return self._counter.count_tokens(text)

    async def embed(self, text: str) -> list[float]:
        return await self.query(text)

    async def embed_many(self, texts: list[str]) -> list[list[float]]:
        return await self._map(self.document, texts)

    async def embed_queries(self, texts: list[str]) -> list[list[float]]:
        """Each text's vector as a query `embed` sends, for a table that stores them."""
        return await self._map(self.query, texts)

    async def embed_searches(self, texts: list[str]) -> list[list[float]]:
        """Each text's vector as a search's query, for a table that stores them."""
        return await self._map(self.search, texts)

    async def _map(self, fetch: Fetch, texts: list[str]) -> list[list[float]]:
        semaphore = asyncio.Semaphore(8)

        async def one(text: str) -> list[float]:
            async with semaphore:
                return await fetch(text)

        # TaskGroup waits for sibling requests to finish cancellation before an
        # error escapes; no provider request may outlive the coordinator fence.
        try:
            async with asyncio.TaskGroup() as group:
                tasks = [group.create_task(one(text)) for text in texts]
        except* customer.HOLDS as held:
            raise _hold_cause(held) from held
        return [task.result() for task in tasks]


def _as_query(fetch: Fetch, counter: TokenCounter) -> Fetch:
    """A hosted client's raw fetch given a query as its `embed` gives one: cut to the
    limit (path "query") and whitespace-normalised, still uncached."""

    async def query(text: str) -> list[float]:
        return await fetch(query_text(await asyncio.to_thread(fit_query, counter, text)))

    return query


def rebuild_target(
    identity: tuple[str, str, int, str, bool], setup: ProviderSetupInput | None
) -> RebuildEmbedder:
    provider, model, dim, url, send_dimensions = identity
    key = (
        setup.keys[provider].get_secret_value()
        if setup is not None and provider in setup.keys
        else environment_provider_key(provider)
    )
    target: TokenCounter
    search: Fetch | None = None  # a search's query cut as any other's
    root = ""
    if provider == "bedrock":
        target = bedrock = BedrockEmbedder(model=model, dim=dim)
        document, query = bedrock._embed_document_raw, _as_query(bedrock._embed_one_raw, target)
    elif provider == "openai":
        target = openai = OpenAIEmbedder(model=model, dim=dim, api_key=key)
        document, query = openai._embed_one_raw, _as_query(openai._embed_one_raw, target)
    elif provider == "gemini":
        target = gemini = GeminiEmbedder(model=model, dim=dim, api_key=key)
        document, query = gemini._embed_one_raw, _as_query(gemini._embed_one_raw, target)
    elif provider == "compatible":
        # No stated limit: the deployment's names the endpoint it serves from, which a
        # rebuild may be moving away from.
        target = compatible = CompatibleEmbedder(
            model=model, dim=dim, base_url=url, send_dimensions=send_dimensions, api_key=key
        )
        document = compatible._embed_one_raw
        query = _as_query(compatible._embed_one_raw, target)
        root = url
    elif provider == "fake":
        target = fake = FakeNGramEmbedder(dim=dim)

        async def fake_document(text: str) -> list[float]:
            return (await fake.embed_many([text]))[0]  # raw, as a write path stores it

        document, query = fake_document, fake.embed
    elif provider == "local":
        target = local = LocalEmbedder(spec=model)
        document, query = local._embed_document_raw, local._embed_query_raw
        search = local._embed_search_raw
    else:
        raise ValueError("Unsupported rebuild provider")
    return RebuildEmbedder(model, dim, document, query, target, search=search, root=root)
