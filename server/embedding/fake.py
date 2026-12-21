"""FakeNGramEmbedder: deterministic, network-free; the dev and test default.

Character trigrams of the lowercased text, each hashed (MD5) into one of
`dim` buckets, then L2-normalised. The same text gives the same vector in
every process; texts sharing trigrams score high cosine. It ranks nothing
like a real model, so production sets `LOOM_EMBEDDING_MODEL`. It counts and limits
inputs as a hosted model does (cl100k, 8,191 tokens), so a path that would send a
provider an input past its limit fails here too.
"""

from __future__ import annotations

import hashlib
import math
from typing import ClassVar

from server.embedding import _provider
from server.embedding.normalize import query_text
from server.llm import customer


def fake_model_name(dim: int) -> str:
    """The stored label of the deterministic embedder at this width."""
    return f"fake-ngram-{dim}"


class FakeNGramEmbedder:
    # The module that reports this client's usage (usage meter); "": it sends no provider
    # request.
    usage_reporter: ClassVar[str] = ""
    # Not a setting: the most tokens one input may hold, a hosted model's.
    max_input_tokens: ClassVar[int] = 8191

    def __init__(self, *, dim: int = 1024) -> None:
        self.dim = dim
        self.model_name = fake_model_name(dim)

    def count_tokens(self, text: str) -> int:
        return _provider.count_tokens(text)

    async def embed(self, text: str) -> list[float]:
        # Queries are whitespace-normalised like the real providers';
        # `embed_many` (the write path) is raw. It checks the call's customer
        # as a metered provider would, so a path that names none fails in tests.
        await customer.require()
        return self._embed_raw(query_text(_provider.fit_query(self, text)))

    def _embed_raw(self, text: str) -> list[float]:
        text = text.lower().strip()
        vec = [0.0] * self.dim
        if len(text) < 3:
            # Pad so a one- or two-character text still has a trigram.
            text = text + "   "
        for i in range(len(text) - 2):
            trigram = text[i : i + 3]
            bucket = (
                int.from_bytes(hashlib.md5(trigram.encode("utf-8")).digest()[:4], "big") % self.dim
            )
            vec[bucket] += 1.0
        norm = math.sqrt(sum(x * x for x in vec))
        if norm > 0:
            vec = [x / norm for x in vec]
        return vec

    async def embed_many(self, texts: list[str]) -> list[list[float]]:
        """One vector per raw text, in input order; a text past the limit refuses the call."""
        await customer.require()
        for text in texts:
            _provider.check_size(
                text, self.max_input_tokens, self.model_name, count=self.count_tokens
            )
        return [self._embed_raw(t) for t in texts]

    async def _embed_document_raw(self, text: str) -> list[float]:
        """One document's vector, raw, as `embed_many` stores it: a rebuild embeds with it."""
        return (await self.embed_many([text]))[0]
