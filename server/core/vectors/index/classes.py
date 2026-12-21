"""The vector class of every vector column in Loom's schema.

A vector class is the unit a vector search method is chosen for: `documents`,
`memory`, `code`, `conversations`, `entities`, `tracker` or `other`. Each vector
column of `schemas/schema.sql` belongs to one class, or is excluded with the reason
no search method applies to it (a copy of another class's column, a cache, a list of
scores). `tests/unit/test_vector_classes.py` fails on a vector column this map does
not name, so a new table states its class before any search ranks it.

`CLASS_TABLES` names, for each base table of a class, the state table its method
rows live in (memory's in `loom.memory_vector_state`, every other class's in
`loom.chunk_vector_state`) and the graph index tables built from it.

Pure: no I/O.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Final, Literal, get_args

from server.core.vectors import code_tables

VectorClass = Literal[
    "documents", "memory", "code", "conversations", "entities", "tracker", "other"
]
VECTOR_CLASSES: Final[tuple[VectorClass, ...]] = get_args(VectorClass)
# The vector search methods a scope can be set to; `methods.method_for` resolves the one
# a reader serves.
Method = Literal["exact", "codes_first", "hnsw", "ivf"]


@dataclass(frozen=True)
class Excluded:
    """A vector-typed column no search method applies to, and why."""

    reason: str


@dataclass(frozen=True)
class ClassTables:
    """One base table of a class, and where its method state and graph index rows live."""

    # The table whose vector column a search of the class ranks.
    base: str
    # The state table holding the class's slots.
    state: str
    # The graph index tables built from the base table, read by a scope on `hnsw`.
    graph: tuple[str, ...] = ()


# (table, column) without the database. Every float-array column of schemas/schema.sql
# is a key. A class's first column is its base column: its codec decides the class's
# scan method.
VECTOR_COLUMNS: Final[Mapping[tuple[str, str], VectorClass | Excluded]] = MappingProxyType(
    {
        ("chunks", "embedding"): "documents",
        ("memory_embeddings", "embedding"): "memory",
        ("memory_embeddings", "memory_key_embedding"): "memory",
        ("memory_chunks", "embedding"): "memory",
        ("code_chunks", "embedding"): "code",
        ("code_chunks_prefix", "embedding"): "code",
        ("code_summaries", "embedding"): "code",
        ("code_answers", "question_embedding"): "code",
        ("conversation_embeddings", "embedding"): "conversations",
        ("session_summaries", "summary_embedding"): "conversations",
        ("entity_vectors", "entity_embedding"): "entities",
        ("entity_summaries", "summary_embedding"): "entities",
        ("qa_item_embeddings", "embedding"): "tracker",
        ("categories", "embedding"): "other",
        ("query_nodes", "embedding"): "other",
        ("events", "embedding"): "other",
        ("chunk_vectors", "embedding"): Excluded(
            "the documents graph table: a copy of chunks.embedding"
        ),
        ("memory_vectors", "embedding"): Excluded(
            "the memory graph table: a copy of memory_embeddings.embedding"
        ),
        ("embedding_cache", "embedding"): Excluded(
            "a cache of provider embeddings by text; no search ranks it"
        ),
        ("search_trace_log", "returned_scores"): Excluded("scores of returned hits, not a vector"),
        ("code_search_trace", "returned_scores"): Excluded("scores of returned hits, not a vector"),
        ("discussion_turns", "turn_confidence"): Excluded("per-turn confidences, not a vector"),
        ("events", "scores"): Excluded("scores of an event's hits, not a vector"),
        ("knowledge_catalog_index", "embedding"): Excluded(
            "catalogue card lines, compared whole: a search reads every live line of its"
            " namespaces, at most catalog_section.INDEX_LINES_MAX each"
        ),
    }
)

_CHUNK_STATE: Final = "loom.chunk_vector_state"
_MEMORY_STATE: Final = "loom.memory_vector_state"
# One entry per base table of a class, the table of its base column first.
CLASS_TABLES: Final[Mapping[VectorClass, tuple[ClassTables, ...]]] = MappingProxyType(
    {
        "documents": (ClassTables("loom.chunks", _CHUNK_STATE, ("loom.chunk_vectors",)),),
        "memory": (
            ClassTables("loom.memory_embeddings", _MEMORY_STATE, ("loom.memory_vectors",)),
            ClassTables("loom.memory_chunks", _MEMORY_STATE),
        ),
        "code": tuple(
            ClassTables(f"loom.{t}", _CHUNK_STATE)
            for t in ("code_chunks", "code_chunks_prefix", "code_summaries", "code_answers")
        ),
        "conversations": (
            ClassTables("loom.conversation_embeddings", _CHUNK_STATE),
            ClassTables("loom.session_summaries", _CHUNK_STATE),
        ),
        "entities": (
            ClassTables("loom.entity_vectors", _CHUNK_STATE),
            ClassTables("loom.entity_summaries", _CHUNK_STATE),
        ),
        "tracker": (ClassTables("loom.qa_item_embeddings", _CHUNK_STATE),),
        "other": tuple(
            ClassTables(f"loom.{t}", _CHUNK_STATE) for t in ("categories", "query_nodes", "events")
        ),
    }
)


def class_of(table: str, column: str = "embedding") -> VectorClass:
    """The class of a vector column; `table` with or without its database. A code
    label's own table (`LOOM_CODE_VECTOR_TABLES`) holds code chunks, so its `embedding`
    is `code`. Raises ValueError for an excluded or unmapped column, so a new read names
    its class before it ranks."""
    name = table.removeprefix("loom.")
    found = VECTOR_COLUMNS.get((name, column))
    if found is None and column == "embedding" and code_tables.is_chunks_table(table):
        return "code"
    if isinstance(found, Excluded):
        raise ValueError(f"{name}.{column} has no vector class: {found.reason}")
    if found is None:
        raise ValueError(
            f"{name}.{column} has no vector class: map it in server/core/vectors/index/classes.py"
        )
    return found


def columns_of(cls: VectorClass) -> list[tuple[str, str]]:
    """The (table, column) pairs of a class, its base column first."""
    return [key for key, found in VECTOR_COLUMNS.items() if found == cls]
