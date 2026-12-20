"""The generalised rebuild runner's pure parts."""

from __future__ import annotations

from scripts.ops import vector_codec_rebuild as vcr
from server.core.schema.vector_codec_ddl import statement_settings
from tests.unit.codec_states import settings

DDL = """CREATE TABLE loom.memory_chunks
(
    `org` LowCardinality(String),
    `embedding` Array(BFloat16) CODEC(NONE),
    `created_at` DateTime
)
ENGINE = SharedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', created_at)
ORDER BY (org, namespace, session_id, chunk_index, content_sha256)
SETTINGS index_granularity = 256"""


def test_rewrite_ddl_recodes_only_the_vector_column_and_renames() -> None:
    out = vcr.rewrite_ddl(
        DDL, "loom.memory_chunks", "loom.memory_chunks_q", ["embedding"], None, dim=3072
    )
    assert out.startswith("CREATE TABLE loom.memory_chunks_q")
    assert "`embedding` Array(BFloat16) CODEC(Quantized('rabitq', 3072, 0))," in out
    assert "index_granularity = 256" in out and "CODEC(NONE)" not in out


def test_rewrite_ddl_keeps_default_and_chains_a_general_codec() -> None:
    ddl = DDL.replace(
        "`embedding` Array(BFloat16) CODEC(NONE)",
        "`entity_embedding` Array(BFloat16) DEFAULT [] CODEC(LZ4)",
    )
    out = vcr.rewrite_ddl(
        ddl, "loom.memory_chunks", "loom.memory_chunks_q", ["entity_embedding"], "LZ4", dim=3072
    )
    assert (
        "`entity_embedding` Array(BFloat16) DEFAULT [] CODEC(Quantized('rabitq', 3072, 0), LZ4),"
        in out
    )


def test_rewrite_ddl_moves_a_float32_column_to_coded_bfloat16() -> None:
    # Loom.qa_item_embeddings was created Array(Float32) with no codec.
    ddl = DDL.replace(
        "`embedding` Array(BFloat16) CODEC(NONE)", "`embedding` Array(Float32) DEFAULT []"
    )
    out = vcr.rewrite_ddl(
        ddl,
        "loom.memory_chunks",
        "loom.memory_chunks_q",
        ["embedding"],
        None,
        granularity=256,
        dim=3072,
    )
    assert "`embedding` Array(BFloat16) DEFAULT [] CODEC(Quantized('rabitq', 3072, 0))," in out
    assert "Float32" not in out and "index_granularity = 256" in out


def test_recall_gate_ranks_a_float32_source_at_bfloat16() -> None:
    f32 = DDL.replace(
        "`embedding` Array(BFloat16) CODEC(NONE)", "`embedding` Array(Float32) DEFAULT []"
    )
    assert vcr.exact_vector_expr(f32, "embedding") == "CAST(embedding AS Array(BFloat16))"
    assert vcr.exact_vector_expr(DDL, "embedding") == "embedding"


def test_parse_engine_reads_version_and_sorting_key() -> None:
    engine, version, key = vcr.parse_engine(DDL)
    assert engine == "SharedReplacingMergeTree" and version == "created_at"
    assert key == ["org", "namespace", "session_id", "chunk_index", "content_sha256"]
    plain = DDL.replace(
        "SharedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', created_at)",
        "SharedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')",
    )
    assert vcr.parse_engine(plain)[1] is None


def test_replace_select_pads_every_named_column() -> None:
    sel = vcr.replace_select(["embedding", "memory_key_embedding"], dim=3072)
    assert sel.startswith("SELECT * REPLACE (")
    assert sel.count("arrayResize(CAST([] AS Array(BFloat16)), 3072, toBFloat16(0))") == 2
    assert "AS memory_key_embedding" in sel


def test_the_twin_create_asks_for_suspicious_codecs_only_when_chained() -> None:
    # allow_suspicious_codecs is readonly on ClickHouse Cloud, so it is sent only
    # when chaining, and only where this user may change it.
    plain = vcr.rewrite_ddl(
        DDL, "loom.memory_chunks", "loom.memory_chunks_q", ["embedding"], None, dim=3072
    )
    chained = vcr.rewrite_ddl(
        DDL, "loom.memory_chunks", "loom.memory_chunks_q", ["embedding"], "LZ4", dim=3072
    )
    assert statement_settings(plain, settings()) == {"enable_quantized_codec": 1}
    assert statement_settings(chained, settings()) == {
        "enable_quantized_codec": 1,
        "allow_suspicious_codecs": 1,
    }
    assert statement_settings(chained, settings("on", "on")) == {}


def test_rows_settled_tolerates_half_a_percent_only() -> None:
    # A fresh SharedMergeTree twin can read a few percent fewer rows under FINAL seconds
    # after the copy than the source it matches later; the runner retries the count
    # instead of failing on the first reading.
    assert vcr.rows_settled(1_747_962, 1_747_962)
    assert vcr.rows_settled(1_740_000, 1_747_962)
    assert not vcr.rows_settled(1_656_313, 1_747_962)
    assert vcr.COUNT_SETTLE_ATTEMPTS * vcr.COUNT_SETTLE_SLEEP_S >= 60


def test_rewrite_ddl_method_flag_names_the_quantization(monkeypatch) -> None:
    # `--method turboquant` builds the twin with two-bit codes; the default
    # stays rabitq so every existing invocation renders byte-for-byte as before.
    default = vcr.rewrite_ddl(
        DDL, "loom.memory_chunks", "loom.memory_chunks_q", ["embedding"], None, dim=3072
    )
    explicit = vcr.rewrite_ddl(
        DDL, "loom.memory_chunks", "loom.memory_chunks_q", ["embedding"], None, "rabitq", dim=3072
    )
    assert default == explicit
    out = vcr.rewrite_ddl(
        DDL,
        "loom.memory_chunks",
        "loom.memory_chunks_q",
        ["embedding"],
        None,
        "turboquant",
        dim=3072,
    )
    assert "`embedding` Array(BFloat16) CODEC(Quantized('turboquant', 3072, 0))," in out
    assert "rabitq" not in out
    chained = vcr.rewrite_ddl(
        DDL, "loom.memory_chunks", "loom.memory_chunks_q", ["embedding"], "LZ4", "int8", dim=3072
    )
    assert "CODEC(Quantized('int8', 3072, 0), LZ4)," in chained
    assert vcr.codec_method(" TurboQuant ") == "turboquant"


def test_rewrite_ddl_refuses_an_unmeasured_method() -> None:
    import pytest

    # 26.8.1.187 knows rabitq / turboquant / int8 at this arity; `mrl` and `pq` (the release-note
    # names) are "Unknown quantization method" (code 117) and would fail the CREATE anyway.
    for bad in ("mrl", "pq", "bogus", "prefix", "product"):
        with pytest.raises(SystemExit):
            vcr.rewrite_ddl(
                DDL,
                "loom.memory_chunks",
                "loom.memory_chunks_q",
                ["embedding"],
                None,
                bad,
                dim=3072,
            )
    assert vcr.CODEC_METHODS == ("rabitq", "turboquant", "int8")


ME_DDL = """CREATE TABLE loom.memory_embeddings
(
    `org` LowCardinality(String),
    `embedding` Array(BFloat16) CODEC(Quantized('rabitq', 3072, 0)),
    `memory_key_embedding` Array(BFloat16) DEFAULT [] CODEC(Quantized('rabitq', 3072, 0), LZ4),
    `embedding_dim` UInt16 DEFAULT 0
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (org, namespace)
SETTINGS index_granularity = 8192"""


def test_rewrite_ddl_recodes_an_already_coded_column_exactly() -> None:
    # A nested CODEC(Quantized(...)) clause is replaced whole: the method change
    # and the patch-free rebuild of a coded table both start from one.
    out = vcr.rewrite_ddl(
        ME_DDL,
        "loom.memory_embeddings",
        "loom.memory_embeddings_q",
        ["embedding", "memory_key_embedding"],
        None,
        "turboquant",
        dim=3072,
    )
    assert "`embedding` Array(BFloat16) CODEC(Quantized('turboquant', 3072, 0)),\n" in out
    assert (
        "`memory_key_embedding` Array(BFloat16) DEFAULT [] CODEC(Quantized('turboquant', 3072, 0)),\n"
        in out
    )
    assert "rabitq" not in out and "LZ4" not in out and ")))" not in out


def test_twin_read_is_the_codes_at_the_leg_multiplier() -> None:
    dist, st = vcr.twin_read("embedding", "[1]", 10.0)
    assert dist == "cosineDistance(embedding, [1])"
    assert st == {
        "vector_search_use_quantized_codes": 1,
        "vector_search_index_fetch_multiplier": 10.0,
    }
    real = vcr.vector_filter("embedding", dim=3072)
    assert "length(embedding) = 3072" in real and "arrayExists(x -> x != 0, embedding)" in real


def test_the_width_preflight_counts_other_non_empty_widths_as_loom_serves_them() -> None:
    assert vcr.read_final(vcr.parse_engine(DDL)[0]) == " FINAL"
    assert vcr.read_final("SharedMergeTree") == ""
    mixed = vcr.mixed_width_sql("memory_chunks", "embedding", " FINAL", dim=3072)
    assert "FROM loom.memory_chunks FINAL" in mixed
    assert "length(embedding) != 3072 AND arrayExists(x -> x != 0, embedding)" in mixed
    assert "FINAL" not in vcr.mixed_width_sql("chunks", "embedding", "", dim=3072)


def test_parse_engine_reads_the_version_of_a_non_replicated_or_is_deleted_engine() -> None:
    shared = (
        "SharedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', created_at)"
    )
    oss = DDL.replace(shared, "ReplacingMergeTree(created_at)")
    assert vcr.parse_engine(oss)[:2] == ("ReplacingMergeTree", "created_at")
    deleted = DDL.replace("'{replica}', created_at)", "'{replica}', version, is_deleted)")
    assert vcr.parse_engine(deleted)[1] == "version"
    assert vcr.parse_engine(DDL.replace(shared, "ReplacingMergeTree()"))[1] is None


def test_a_coded_live_table_is_on_target_and_a_chained_ask_is_not() -> None:
    cols = ["embedding", "memory_key_embedding"]
    coded = vcr.rewrite_ddl(
        ME_DDL, "loom.memory_embeddings", "loom.memory_embeddings", cols, None, dim=3072
    )
    assert vcr.on_target(coded, cols, None, "rabitq", 3072)
    assert vcr.on_target(ME_DDL, cols, "LZ4", "rabitq", 3072) is False


def test_a_key_is_mismatched_only_when_both_sides_hold_it() -> None:
    """With join_use_nulls=0 a key one side lacks reads defaults there; counted as
    mismatched too, a key erased from the source would never read as twin-only alone."""
    hashed = ["org", "deleted_at"]
    for version in ("created_at", None):
        sql = vcr.consistency_sql(
            "memory_chunks", "memory_chunks_rebuild", "", version, ["org"], hashed, [], dim=8
        )
        assert "countIf(s.__present = 1 AND t.__present = 1 AND (" in sql
        assert "countIf(t.__present = 0) AS source_only" in sql
        assert "countIf(s.__present = 0) AS twin_only" in sql
    plain = vcr.consistency_sql(
        "chunks", "chunks_rebuild", "", None, ["org", "namespace"], hashed, [], dim=8
    )
    # without a version column each key compares its row count
    assert "s.n != t.n" in plain and "count() AS n" in plain
    assert "GROUP BY org, namespace" in plain


def test_the_consistency_read_hashes_each_row_it_compares() -> None:
    """A change that keeps the key and its version (an UPDATE of any column, a tombstone)
    shows only in the hash; `tuple` keeps a NULL column from making the hash NULL. The
    source's vector is hashed as the copy writes it, the twin's as it is stored."""
    sql = vcr.consistency_sql("t", "t_rebuild", " FINAL", "v", ["org"], ["org", "v"], ["e"], dim=3)
    stored = vcr.stored_vector("e", dim=3)
    assert "CAST(e AS Array(BFloat16))" in stored
    assert f"cityHash64(tuple(`org`, `v`, {stored}))" in sql
    assert "cityHash64(tuple(`org`, `v`, `e`))" in sql
    assert "s.__hash != t.__hash" in sql


def test_the_pre_swap_mutation_read_counts_finished_mutations_since_the_copy() -> None:
    sql = vcr.mutations_sql("system.mutations", 1_700_000_000)
    assert "NOT is_done OR create_time >= toDateTime(1700000000)" in sql
    assert "table = {t:String}" in sql


def test_the_newer_read_counts_each_side_of_a_mismatched_key() -> None:
    sql = vcr.newer_sql("a", "b", " FINAL", "created_at", ["org", "id"])
    assert "countIf(o.v > n.v), countIf(o.v < n.v)" in sql
    assert "created_at AS v" in sql and "USING (org, id)" in sql
    # without a version column the row count stands in for it
    assert "count() AS v" in vcr.newer_sql("a", "b", "", None, ["org", "id"])


def test_the_tie_read_counts_keys_with_more_than_one_row_at_their_newest_version() -> None:
    sql = vcr.tied_keys_sql("memory_chunks", "created_at", ["org", "id"])
    assert "argMax(n, created_at)" in sql and "countIf(n_at_max > 1)" in sql
    assert "GROUP BY org, id, created_at" in sql
