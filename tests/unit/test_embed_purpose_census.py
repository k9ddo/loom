"""Every function under server/, outside server/embedding/, that calls a method named
`embed` is listed with why its vector is a query's.

`embed` is an embedder's query path and `embed_many` its document path: a model with a
query instruction (`PinnedModel.query_prefix`) gives it to `embed` alone, and Bedrock asks
for a query vector there. A vector stored for search goes through `embed_many` (or
`documents.document_vector`); one written through `embed` would be a query's vector
compared as a document. A function that calls `embed` and is not listed fails here. The
list holds (file, function) pairs, not calls, so another call inside a listed function
passes. The calls whose text is a search's query cut it as a search does
(`SEARCH_QUERY_CALLS`).
"""

from __future__ import annotations

import ast
from functools import cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

# (file, the function the call is in) -> why its vector is a query's
QUERY_CALLS: dict[tuple[str, str], str] = {
    ("server/cli/code_backfill.py", "_refused_credential"): "a credential check, never stored",
    ("server/code/app/answers.py", "ask"): (
        "code.ask's question; `code_answers` stores it as a query vector, rebuilt as one"
    ),
    ("server/code/app/bisect_fusion.py", "_embed"): "a bisect's search text",
    ("server/code/app/search/hyde.py", "_hyde_leg_rows"): (
        "a search's hypothetical answer, never stored. It stays a query: Bedrock embeds it as "
        "a search_query, and embedding it as a document would change that leg's ranking. "
        "Whether an asymmetric model ranks it better as a document is open, and needs a "
        "paired benchmark"
    ),
    ("server/code/app/search/vector.py", "_embed_timed"): "code.search's query",
    ("server/identity/app/namespace_catalog.py", "handle_namespace_search_categories"): (
        "a category search's query"
    ),
    ("server/knowledge/app/knowledge_search.py", "shared_passages"): "a document search's query",
    ("server/knowledge/app/session_search.py", "_meaning"): "a session search's query",
    ("server/memory/app/ask/identifiers.py", "_mention_window_chunks"): "memory.ask's question",
    ("server/memory/app/ask/identifiers.py", "_inject_identifier_memories"): (
        "memory.ask's question"
    ),
    ("server/memory/app/embedder_calibration.py", "_embed_pair"): (
        "the query side of a calibration pair; its document side goes through embed_many"
    ),
    ("server/memory/app/handlers.py", "nearest_existing_rows"): "a search for nearby facts",
    ("server/memory/app/procedure.py", "_goal_similarities"): "a goal searched for",
    ("server/memory/app/profile_search.py", "_similarities"): "a profile search's query",
    ("server/memory/app/reused_vectors.py", "embed"): (
        "forwards the query path; its embed_many forwards documents"
    ),
    ("server/memory/app/stack_knowledge.py", "collect"): "the seed a document read searches by",
    ("server/tracker/app/similar.py", "_vector_query"): (
        "tracker.similar's pasted text and tracker.duplicate_check's draft; an item is "
        "embedded as a document, also for the trackers linked beside the one that holds it"
    ),
}

# The listed calls whose text is a search's query, in a read its caller waits on: each cuts
# it as every leg of a search cuts it (`bound.fit_search_query`) before `embed`, so that the
# legs share one vector and, on a local model with a query lane, it runs beside a
# document. Every other call keeps the input limit: its text is not such a query (a
# question whose answer is cached, a draft, a bisect's report, a hypothetical passage,
# extraction's context, a worker's search, a calibration pair's query side, a credential
# check), or, for code.search, is an issue body it embeds by its first 512 words.
SEARCH_QUERY_CALLS: frozenset[tuple[str, str]] = frozenset(
    {
        ("server/identity/app/namespace_catalog.py", "handle_namespace_search_categories"),
        ("server/knowledge/app/session_search.py", "_meaning"),
        ("server/memory/app/ask/identifiers.py", "_mention_window_chunks"),
        ("server/memory/app/ask/identifiers.py", "_inject_identifier_memories"),
        ("server/memory/app/procedure.py", "_goal_similarities"),
        ("server/memory/app/profile_search.py", "_similarities"),
        ("server/memory/app/stack_knowledge.py", "collect"),
    }
)


@cache
def _embed_calls() -> frozenset[tuple[str, str]]:
    """Each (file, function) under server/, outside server/embedding/, that calls embed."""
    found: set[tuple[str, str]] = set()
    for path in sorted((ROOT / "server").rglob("*.py")):
        rel = path.relative_to(ROOT)
        source = path.read_text()
        if rel.parts[1] == "embedding" or "embed(" not in source:
            continue  # a call to it names it, so a file that never does is not parsed

        def visit(node: ast.AST, function: str, rel: Path = rel) -> None:
            for child in ast.iter_child_nodes(node):
                inner = function
                if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef):
                    inner = child.name
                if (
                    isinstance(child, ast.Call)
                    and isinstance(child.func, ast.Attribute)
                    and child.func.attr == "embed"
                ):
                    found.add((rel.as_posix(), inner))
                visit(child, inner)

        visit(ast.parse(source, filename=str(path)), "<module>")
    return frozenset(found)


def test_every_embed_call_outside_the_embedders_is_a_listed_query() -> None:
    unlisted = sorted(_embed_calls() - set(QUERY_CALLS))
    assert not unlisted, (
        "a call to embed() is a query's vector; a stored document goes through embed_many "
        "or documents.document_vector. List a query call here with its reason:\n"
        + "\n".join(f"{file}: {function}" for file, function in unlisted)
    )


def test_the_list_names_only_calls_that_exist() -> None:
    gone = sorted(set(QUERY_CALLS) - _embed_calls())
    assert not gone, "delete these from QUERY_CALLS:\n" + "\n".join(map(str, gone))


def _cuts_as_a_search(file: str, function: str) -> bool:
    """Whether `function` in `file` calls `fit_search_query`."""
    for fn in ast.walk(ast.parse((ROOT / file).read_text(), filename=file)):
        if isinstance(fn, ast.FunctionDef | ast.AsyncFunctionDef) and fn.name == function:
            for node in ast.walk(fn):
                if (
                    isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Name)
                    and node.func.id == "fit_search_query"
                ):
                    return True
    return False


def test_a_search_s_query_is_cut_as_every_leg_of_a_search_cuts_it() -> None:
    assert SEARCH_QUERY_CALLS <= set(QUERY_CALLS)
    cut = {call for call in QUERY_CALLS if _cuts_as_a_search(*call)}
    assert cut == SEARCH_QUERY_CALLS, (
        f"uncut: {sorted(SEARCH_QUERY_CALLS - cut)}; cut but not listed: "
        f"{sorted(cut - SEARCH_QUERY_CALLS)}"
    )
