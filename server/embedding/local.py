"""Local CPU embedder via `fastembed` (ONNX), no API key: `local` or
`local:<alias>`.

The released stack's embedder. The models are lower-dim and weaker on
paraphrase-heavy retrieval than the hosted ones; the trade is no vendor and no
network: their files are pinned and checked (`local_models`), and the image carries
the default one. Each emits its own dim and cosine distribution, which
`LOOM_ADAPTIVE_THRESHOLDS` calibrates the search gates to, and switching to or from
one needs a full re-embed.

Each model counts an input with its own tokenizer and refuses one past its pinned limit
(`PinnedModel.max_input_tokens`): the runtime would otherwise keep its head silently.

`fastembed` and `tokenizers` are the optional `local-embedder` extra, imported lazily.
"""

from __future__ import annotations

import asyncio
import logging
import math
import threading
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from typing import ClassVar, Protocol

from server.embedding import local_models
from server.embedding._cache import cached_embed
from server.embedding._provider import check_size, fit_query
from server.settings.catalog import DEFAULT_LOCAL_EMBEDDING_MODEL, LOCAL_EMBEDDING_MODELS

log = logging.getLogger(__name__)


class _Vector(Protocol):
    """One model output row (a numpy array in fastembed)."""

    def tolist(self) -> list[float]: ...


class _TextEmbedding(Protocol):
    """The part of `fastembed.TextEmbedding` this module calls."""

    def embed(self, documents: list[str], *, batch_size: int) -> Iterable[_Vector]: ...


class _Encoding(Protocol):
    @property
    def ids(self) -> list[int]: ...


class _Tokenizer(Protocol):
    """The part of `tokenizers.Tokenizer` this module calls."""

    def encode(self, sequence: str) -> _Encoding: ...


def _alias(spec: str) -> str:
    """`local` or `local:<alias>` -> the alias; ValueError on an unknown one."""
    if spec == "local":
        alias = DEFAULT_LOCAL_EMBEDDING_MODEL
    elif spec.startswith("local:"):
        alias = spec.split(":", 1)[1].strip() or DEFAULT_LOCAL_EMBEDDING_MODEL
    else:
        raise ValueError(f"not a local model spec: {spec!r}")
    if alias not in LOCAL_EMBEDDING_MODELS:
        raise ValueError(
            f"unknown local embedding model alias {alias!r}; supported: "
            f"{sorted(LOCAL_EMBEDDING_MODELS)}"
        )
    return alias


def onnx_threads() -> int:
    """This process's share of the CPUs: every web worker runs its own session."""
    from server.core.web_workers import cpu_limit
    from server.settings import settings

    return max(1, cpu_limit() // max(1, int(settings.web_workers)))


class LocalEmbedder:
    """Synchronous ONNX inference off the event loop: one inference per call on every
    thread the process has (`onnx_threads`), or, in a process that embeds in bulk, one
    per text on one-thread streams (`one_thread_streams`)."""

    # The module that reports this client's usage (usage meter); "": it runs in this
    # process, and no provider bills it.
    usage_reporter: ClassVar[str] = ""

    def __init__(self, spec: str) -> None:
        try:
            from fastembed import TextEmbedding  # noqa: F401
        except ImportError as e:
            from server.core.errors import caller_text
            from server.embedding.embedder import LOCAL_EXTRA_FIX

            # Its text names what failed to import; the log keeps it, a caller gets its kind.
            log.warning("fastembed does not import: %s", e)
            raise ImportError(
                f"The local embedder ({spec}) runs on the fastembed package, which does not "
                f"import here ({caller_text(e)}). {LOCAL_EXTRA_FIX}"
            ) from e

        self.alias = _alias(spec)
        self.model_name = spec
        self.hf_model_id, self.dim = LOCAL_EMBEDDING_MODELS[self.alias]
        # Pinned, so knowing the limit reads no file; only a count loads the tokenizer.
        self.max_input_tokens = local_models.PINNED[self.alias].max_input_tokens
        self._tok: _Tokenizer | None = None
        self._tok_lock = threading.Lock()
        # The query cache's model names the weights, not the spec: `local` and
        # `local:<default alias>` share entries, and none outlives a change of the default.
        self._cache_model = f"local:{self.alias}@{local_models.PINNED[self.alias].revision}"
        self._embedder: _TextEmbedding | None = None  # lazy; loaded on first embed
        self._streams: ThreadPoolExecutor | None = None  # `one_thread_streams`
        self._lock = asyncio.Lock()

    def one_thread_streams(self, processes: int) -> None:
        """Embed one text per inference, each on one thread, as many side by side as
        this process's share of the CPUs when `processes` like it run together (at
        least one), logged as it is set. For a process that embeds in bulk, such as
        `loom code backfill`: the texts of every call in flight share the streams, so
        a large file is not one serial call. A batch pads each text to its longest,
        which on one thread embeds half as many texts a second as one at a time, and
        holds the whole batch's activations where a stream holds one text's."""
        from server.core.web_workers import cpu_limit

        streams = max(1, cpu_limit() // max(1, processes))
        self._streams = ThreadPoolExecutor(streams, thread_name_prefix="loom-embed")
        self._embedder = None  # a session loaded before this holds every thread
        log.info(
            "local embedder %s embeds on one-thread streams (streams=%d, processes=%d)",
            self.model_name,
            streams,
            processes,
        )

    def _tokenizer(self) -> _Tokenizer:
        """The model's tokenizer, loaded once with no truncation and no padding, so a
        count is the whole text's: its files may state a truncation at the limit, which
        would cap every count there."""
        if self._tok is not None:
            return self._tok
        with self._tok_lock:
            if self._tok is None:
                from tokenizers import Tokenizer

                tok = Tokenizer.from_file(
                    str(local_models.tokenizer_dir(self.alias) / "tokenizer.json")
                )
                tok.no_truncation()
                tok.no_padding()
                self._tok = tok
            return self._tok

    def count_tokens(self, text: str) -> int:
        """The tokens the model sees for `text`, its special tokens included."""
        return len(self._tokenizer().encode(text).ids)

    async def _ensure_loaded(self) -> None:
        if self._embedder is not None:
            return
        async with self._lock:
            if self._embedder is not None:  # another task loaded it
                return
            from fastembed import TextEmbedding

            def _load() -> _TextEmbedding:
                path = local_models.model_dir(self.alias)
                self._tokenizer()
                threads = onnx_threads() if self._streams is None else 1
                log.info(
                    "loading local embedder %s from %s (dim=%d, threads=%d)",
                    self.model_name,
                    path,
                    self.dim,
                    threads,
                )
                # fastembed makes a cache directory even for a model it only reads, under the
                # temporary directory (`fastembed_cache`) unless one is named: the model's own is.
                embedder: _TextEmbedding = TextEmbedding(
                    model_name=self.hf_model_id,
                    specific_model_path=str(path),
                    cache_dir=str(path),
                    threads=threads,
                )
                return embedder

            self._embedder = await asyncio.to_thread(_load)

    async def embed(self, text: str) -> list[float]:
        """Unit-norm vector of the whitespace-normalised query; empty -> zeros.

        Through the query cache, as a hosted embedder's: the sections of one
        context.pack (memories, procedures) and the legs of one search embed the
        same text at the same moment, and in a server process an inference holds
        every thread the process has (`onnx_threads`), so the second one waits for the
        first instead of running. A query past the model's limit is cut to it, counted."""
        if self._tok is None:
            await asyncio.to_thread(self._tokenizer)
        text = fit_query(self, text)
        vec, _ = await cached_embed(
            self._cache_model, text, self._embed_one, dim=self.dim, remote=False
        )
        return vec

    async def _embed_one(self, text: str) -> list[float]:
        return (await self._embed([text]))[0]

    async def embed_many(self, texts: list[str]) -> list[list[float]]:
        """One vector per raw text, in input order, off the event loop: from one
        inference call (fastembed batches internally), or across the streams. A text
        past the model's limit refuses the call before any inference."""
        if live := [t for t in texts if t and t.strip()]:
            await asyncio.to_thread(self._check_sizes, live)
        return await self._embed(texts)

    def _check_sizes(self, texts: list[str]) -> None:
        """Refuses the first text past the model's limit (EmbedderInputTooLarge)."""
        for text in texts:
            check_size(text, self.max_input_tokens, self.model_name, count=self.count_tokens)

    async def _embed(self, texts: list[str]) -> list[list[float]]:
        from server.llm import customer
        from server.settings import settings

        # In-process, nothing is sent; checked as a provider is, so a switched-off
        # org gets no vector here either, and a path naming no customer shows.
        await customer.require()
        out = [[0.0] * self.dim for _ in texts]
        live = [i for i, t in enumerate(texts) if t and t.strip()]
        if not live:
            return out
        await self._ensure_loaded()
        embedder = self._embedder
        assert embedder is not None  # _ensure_loaded set it or raised

        def _run(part: list[int], batch_size: int) -> None:
            vectors = embedder.embed([texts[i] for i in part], batch_size=batch_size)
            for i, v in zip(part, vectors, strict=True):
                vec = v.tolist()
                # fastembed models are mostly unit-norm already; make it certain.
                n = math.sqrt(sum(x * x for x in vec)) or 1.0
                out[i] = [x / n for x in vec]

        streams = self._streams
        if streams is None:
            await asyncio.to_thread(_run, live, settings.local_embedding_batch_size)
        else:
            loop = asyncio.get_running_loop()
            await asyncio.gather(*(loop.run_in_executor(streams, _run, [i], 1) for i in live))
        return out
