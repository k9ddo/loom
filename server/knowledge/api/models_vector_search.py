"""Wire models of a namespace's document vector search method: the choice between
brute force and an HNSW index, and the status of the index.

`brute_force` (the default; a namespace that never set the method reads as it): brute
force (full scan). Compares the query with every chunk of the namespace. Highest
recall; time grows with the namespace.

`hnsw`: HNSW index. Takes candidates from a graph index, then ranks them exactly.
Approximate; faster on a large namespace; stores the vectors a second time and uses
ClickHouse memory. Filtered searches still use brute force.

The set is closed: any other word is refused as an invalid value.

The status also reports each vector class's default method, a platform setting. No
search reads it: a namespace with no `method` row is searched by brute force. The memory
default sets the method of a write's conflict check candidate read in such a namespace.
"""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

from server.core.vectors.index import classes
from server.knowledge.domain.vector_search_option import Method, Reason, State
from server.operations.reply_shape import ReplyResume


class VectorSearchStatusInput(ReplyResume):
    """Read a namespace's document vector search method and the status of its index."""

    org: str
    namespace: str


class VectorSearchSetInput(BaseModel):
    """Set a namespace's document vector search method. Setting the method the
    namespace holds changes nothing, except `hnsw` on a failed build, which starts the
    build again."""

    org: str
    namespace: str
    # 'brute_force' is never refused. 'hnsw' is refused, with the sentence in the
    # error, while the status answers `eligible: false`.
    method: Method
    # True changes nothing and answers the status, with the estimate, the reference
    # figures and the refusal a real call would get.
    dry_run: bool = False


class VectorSearchEstimate(BaseModel):
    """What an HNSW index of the namespace's live chunks takes."""

    # Bytes the index table adds on disk: the vectors a second time, and the graph.
    storage_bytes: int
    # Bytes the graph takes in ClickHouse's vector index cache once loaded: the
    # allocator's block model of one graph of the namespace's live chunks.
    memory_bytes: int
    # Seconds the build takes, at least.
    build_seconds: int


class VectorSearchReference(BaseModel):
    """The published benchmark row nearest the namespace's size, at the deployment's
    vector width, for the default search, on synthetic vectors."""

    chunks: int
    dims: int
    # recall@10 against the exact top ten.
    recall_hnsw: float
    recall_brute_force: float
    p95_hnsw_ms: float
    p95_brute_force_ms: float


class VectorClassDefault(BaseModel):
    """One vector class and its default method, a platform setting no search reads."""

    # The class: documents, memory, code, conversations, entities, tracker or other.
    vector_class: classes.VectorClass
    # The class's default method. No search reads it: a namespace with no `method` row is
    # searched by brute force. The memory default sets the method of a write's conflict
    # check candidate read in such a namespace.
    method: classes.Method
    # The class's tables read exactly although the method is codes_first: their vector
    # column carries no Quantized codec.
    exact_tables: list[str] = Field(default_factory=list, max_length=32)


class VectorSearchStatusOutput(BaseModel):
    # What was chosen; 'brute_force' for a namespace that never set it.
    method: Method
    # 'off': no index. 'ready': the index a search reads is built. 'failed': the build
    # failed. 'building': the index is not built yet, or is of another model or width.
    state: State
    # Whether a search of the namespace that sets only its query uses the index now.
    serving: bool
    # Why that search does not use the index, for a namespace whose method is 'hnsw':
    # '' when it serves, else building, merging, page_size, filtered, unverified,
    # erasure, fleet_upgrading, recall_check_failed, queued (the build waits for a free
    # build slot), held (its graphs would pass the vector index memory budget, or fit
    # and its recall check waits for a build slot) or disabled.
    reason: Reason = ""
    # One sentence on what `reason` means and what ends it; '' when the index serves.
    detail: str = ""
    # The embedding model the build is of, or would be.
    embedding_model: str
    # The vector width, in dimensions, the build is of, or would be.
    embedding_dim: int
    # The namespace's live chunks of that model.
    chunks_live: int
    # The rows the index holds.
    chunks_indexed: int = 0
    # The share, 0 to 1, of the index's rows whose chunk is no longer live.
    dead_share: float = 0.0
    # The parts the index is stored in.
    parts: int = 0
    # recall@10 of the index against the exact scan on 30 of the namespace's own
    # chunks, from the last build; null before a build checked it.
    checked_recall: float | None = None
    # When the build was first ready; null before that.
    built_at: datetime | None = None
    # When the index build last verified the index; null unless the state is 'ready'.
    verified_at: datetime | None = None
    # The index's bytes on disk.
    index_bytes: int = 0
    # The bytes the index's graphs take in ClickHouse's vector index cache once loaded,
    # as the build last counted them, or the block model of their parts where it has not.
    memory_bytes: int = 0
    # How memory_bytes was counted: 'observed' (the cache's growth when the build loaded
    # the graphs) or 'block_capacity' (the allocator's block model of their parts).
    memory_counted_by: Literal["observed", "block_capacity"] = "block_capacity"
    # The setting that holds or queues the build: vector_index_memory_budget_bytes,
    # vector_index_memory_org_share_max, vector_index_builds_in_flight or
    # vector_index_builds_in_flight_per_org; '' when none does.
    budget_limit: str = ""
    # What an index of the namespace's live chunks would take.
    estimate: VectorSearchEstimate
    # Null until the benchmark has a row at the deployment's vector width.
    reference: VectorSearchReference | None = None
    # Whether 'hnsw' may be set now.
    eligible: bool
    # The sentence a set to 'hnsw' is refused with; '' when eligible.
    refusal: str = ""
    # Every vector class with its default method, in the order documents, memory, code,
    # conversations, entities, tracker, other. Deployment-wide: no namespace's data.
    class_defaults: list[VectorClassDefault] = Field(default_factory=list, max_length=7)


class VectorSearchSetOutput(VectorSearchStatusOutput):
    # Whether the call wrote a state row; always false on a dry run.
    changed: bool = False
