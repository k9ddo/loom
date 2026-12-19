"""An input that is not a document window is cut to the embedder's limit with the
truncation mark before it is sent, and each cut is counted by who sent it; an
embedder's `embed_many` is reached only through that cut or from a path that names
why it needs none."""

from __future__ import annotations

import ast
from pathlib import Path
from types import SimpleNamespace

import pytest

from server.code.app.index.embed_text import EMBED_MAX_CHARS, clip_for_embedding
from server.core.token_counter import TRUNCATION_MARK
from server.embedding import _provider
from server.embedding.documents import document_vectors, embed_shrinking, fit_inputs
from server.embedding.fake import FakeNGramEmbedder
from server.knowledge.app import knowledge_search
from tests.unit.embedder_tokens import TokenEmbedder, count_embed_inputs

_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def counted(monkeypatch: pytest.MonkeyPatch) -> dict[str, list[dict[str, str]]]:
    return count_embed_inputs(monkeypatch)


def _words(n: int) -> str:
    return " ".join(f"w{i}" for i in range(n))


async def test_fit_inputs_cuts_only_the_long_texts_and_counts_each_once(
    counted: dict[str, list[dict[str, str]]],
) -> None:
    e = TokenEmbedder(limit=64)
    short, long = _words(10), _words(200)
    out = await fit_inputs(e, [short, long, short, long], path="memory")
    assert out[0] == out[2] == short
    assert out[1] == out[3] and out[1].endswith(TRUNCATION_MARK)
    assert e.count_tokens(out[1]) <= 64
    assert counted["cut"] == [{"path": "memory"}] * 2


async def test_an_embedder_with_no_limit_is_never_counted(
    counted: dict[str, list[dict[str, str]]],
) -> None:
    class _NoLimit:
        model_name, dim, max_input_tokens = "no-limit", 8, None

        def count_tokens(self, text: str) -> int:
            raise AssertionError("an embedder with no limit is not counted")

    assert await fit_inputs(_NoLimit(), ["x" * 100_000], path="query") == ["x" * 100_000]  # type: ignore[arg-type]
    assert counted["cut"] == []


async def test_document_vectors_send_the_cut_texts(
    counted: dict[str, list[dict[str, str]]],
) -> None:
    e = TokenEmbedder(limit=64)
    vectors = await document_vectors(e, [_words(5), _words(100)], path="memory")
    assert len(vectors) == 2
    ((first, second),) = e.calls
    assert first == _words(5) and second.endswith(TRUNCATION_MARK)
    assert counted["cut"] == [{"path": "memory"}]


async def test_clip_for_embedding_cuts_at_the_character_cap_for_an_embedder_with_no_limit(
    counted: dict[str, list[dict[str, str]]],
) -> None:
    short, out = await clip_for_embedding(["short", "x" * 50_000], None)
    assert short == "short"
    assert len(out) == EMBED_MAX_CHARS and out.endswith(TRUNCATION_MARK)
    assert counted["cut"] == [{"path": "code"}]


async def test_clip_for_embedding_cuts_at_the_embedders_token_limit(
    counted: dict[str, list[dict[str, str]]],
) -> None:
    e = TokenEmbedder(limit=64)
    out, short = await clip_for_embedding([_words(5_000), _words(5)], e)
    assert out.endswith(TRUNCATION_MARK) and e.count_tokens(out) <= 64
    assert short == _words(5)
    assert counted["cut"] == [{"path": "code"}]  # one per text, by either cut


async def test_a_code_card_is_cut_as_its_recovery_and_rebuild_cut_it(
    counted: dict[str, list[dict[str, str]]],
) -> None:
    """Fails when the summary worker sends a card past the character cap whole: its vector
    would be another text's than the one the recovery worker and a rebuild embed."""
    from server.code.workers import summary

    e = TokenEmbedder(limit=10_000)
    card = "x" * (EMBED_MAX_CHARS + 1_000)  # three tokens: only the character cap cuts it
    live = {"org": "acme", "namespace": "code-a", "scope_type": "file", "scope_path": "a.py"}
    row = await summary._card_row(e, live, card, "llm", "h")
    ((sent,),) = e.calls
    assert len(sent) == EMBED_MAX_CHARS and sent.endswith(TRUNCATION_MARK)
    assert counted["cut"] == [{"path": "code"}]
    assert row["summary"] == card and len(row["embedding"]) == e.dim


async def test_embed_shrinking_counts_each_halving(
    counted: dict[str, list[dict[str, str]]],
) -> None:
    """The provider refuses what Loom's count passed: each halving is a counted cut."""

    class _Refusing(TokenEmbedder):
        async def embed_many(self, texts: list[str]) -> list[list[float]]:
            if len(texts[0]) > 1_000:
                self.calls.append(list(texts))
                raise RuntimeError("400 Bad Request: input is too long")
            return await super().embed_many(texts)

    e = _Refusing(limit=10_000)
    await embed_shrinking(e, "x" * 3_000, path="code")
    assert [len(c[0]) for c in e.calls[:-1]] == [3_000, 1_500 + len(TRUNCATION_MARK)]
    assert counted["cut"] == [{"path": "code"}] * 2


async def test_embed_shrinking_first_cuts_to_the_embedders_limit(
    counted: dict[str, list[dict[str, str]]],
) -> None:
    e = TokenEmbedder(limit=64)
    await embed_shrinking(e, _words(1_000), path="memory")
    ((sent,),) = e.calls
    assert sent.endswith(TRUNCATION_MARK) and counted["cut"] == [{"path": "memory"}]


async def test_the_fake_embedder_cuts_a_query_past_its_limit(
    monkeypatch: pytest.MonkeyPatch, counted: dict[str, list[dict[str, str]]]
) -> None:
    monkeypatch.setattr(_provider, "_encoder", lambda: None)
    await FakeNGramEmbedder(dim=8).embed("x " * 40_000)  # 20,001 tokens by the estimate
    assert counted["cut"] == [{"path": "query"}]


async def test_a_span_window_past_the_limit_is_cut_and_still_narrows(
    counted: dict[str, list[dict[str, str]]],
) -> None:
    """Fails when a sentence window is sent whole: the embedder refuses it, and every hit
    of the search loses its span."""
    e = TokenEmbedder(limit=64)
    long_sentence = "Alpha " + _words(100) + "."
    content = f"{long_sentence} Beta one. Gamma two."
    # A hit's text is judged by where it is stored (`hit_documents.stored_at`).
    hit = SimpleNamespace(
        content=content, span="", namespace="team", source_uri="d", _stored_at=None
    )
    await knowledge_search._narrow_spans(e, [1.0] * e.dim, [hit])  # type: ignore[arg-type, list-item]
    assert hit.span
    ((first, *_),) = e.calls
    assert first.endswith(TRUNCATION_MARK) and e.count_tokens(first) <= 64
    assert counted["cut"] == [{"path": "span"}]


# Modules that call `embed_many` with inputs no cut reaches, each with the reason.
_DIRECT_EMBED_MANY = {
    "server/embedding/": "the embedders themselves, and the cut and its callers' helpers",
    "server/insights/app/provider_rebuild_batch.py": (
        "its code tables' texts passed clip_for_embedding; a query table's go through "
        "embed_queries or embed_searches, which cut as its writer's embed or search does; "
        "every other table's pass fit_inputs on the path its write path cuts on"
    ),
    "server/cli/code_maintenance.py": "its input passed clip_for_embedding",
    "server/code/app/index/ingest.py": "its inputs passed clip_for_embedding",
    "server/code/app/index/round_models.py": "its inputs passed clip_for_embedding",
    "server/code/workers/embed_recovery.py": "its inputs passed clip_for_embedding",
    "server/code/workers/summary.py": "its input passed clip_for_embedding",
    "server/knowledge/app/vector_reuse.py": (
        "document windows, which fit the embedder's limit by its own count; one past it is refused"
    ),
    "server/memory/workers/embedding.py": (
        "its inputs pass fit_inputs once in _embed_group, before a failed batch is halved"
    ),
}


def _direct_calls(tree: ast.AST) -> list[int]:
    """Lines of each `.embed_many(` call whose first argument is not
    `await fit_inputs(...)`, and of each `getattr(..., "embed_many", ...)`."""
    found: list[int] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if isinstance(func, ast.Attribute) and func.attr == "embed_many":
            first = node.args[0] if node.args else None
            if isinstance(first, ast.Await):
                first = first.value
            cut = (
                isinstance(first, ast.Call)
                and isinstance(first.func, ast.Name)
                and first.func.id == "fit_inputs"
            )
            if not cut:
                found.append(node.lineno)
        elif (
            isinstance(func, ast.Name)
            and func.id == "getattr"
            and len(node.args) >= 2
            and isinstance(node.args[1], ast.Constant)
            and node.args[1].value == "embed_many"
        ):
            found.append(node.lineno)
    return found


def test_only_window_paths_call_embed_many() -> None:
    """A new caller cuts its inputs (`embedder.embed_many(await fit_inputs(...))`), or joins
    the list above with the reason it needs no cut."""
    offenders: list[str] = []
    for path in sorted((_ROOT / "server").rglob("*.py")):
        rel = path.relative_to(_ROOT).as_posix()
        if any(rel == m or (m.endswith("/") and rel.startswith(m)) for m in _DIRECT_EMBED_MANY):
            continue
        source = path.read_text()
        if "embed_many" in source:
            offenders += [f"{rel}:{line}" for line in _direct_calls(ast.parse(source))]
    assert not offenders, f"embed_many without fit_inputs: {offenders}"


def test_every_listed_module_still_calls_embed_many_directly() -> None:
    for listed in _DIRECT_EMBED_MANY:
        paths = sorted((_ROOT / listed).rglob("*.py")) if listed.endswith("/") else [_ROOT / listed]
        assert any(_direct_calls(ast.parse(p.read_text())) for p in paths), listed
