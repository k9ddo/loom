-- loom.live_handles: one row per page of a live result cut to its reply budget
-- (docs/features/live-queries.md#reply-budget-and-handles). Rows hold upstream rows and,
-- on page 0, the call that made them, read back only by the caller's principal set.
-- Erased with their namespace or their writer. Kept 900 s past their expiry, so an
-- expired handle can still name the call that makes it again; TTL drops a part whole once
-- every row in it is that far past, a partition holds one hour of expiries and takes such
-- a drop at most every 900 s (merge_with_ttl_timeout, 4 h by default), so a row is gone
-- within 75 minutes of its own. Written only once every live replica runs this migration
-- (handles.HANDLES_MIGRATION).
CREATE TABLE IF NOT EXISTS loom.live_handles
(
    `org` LowCardinality(String),
    -- The namespace the page's rows were read in.
    `namespace` LowCardinality(String),
    -- lh_<expiry in base 36>_<32 hex>
    `handle_id` String,
    `page` UInt32,
    `agent` String DEFAULT '-',
    `user_id` String DEFAULT '-',
    `session_id` String DEFAULT '-',
    `actor` String,
    `source_class` LowCardinality(String) DEFAULT 'external',
    -- The principal-set digest of the caller that stored it.
    `principal` String,
    `source_id` String,
    `source_name` String,
    -- <namespace>/<live source>/<operation>
    `op_address` String,
    -- The digest of the operation and its parameters, and of the parameters alone.
    `digest` String,
    `params_digest` String,
    -- JSON of the operation's audience, '' for none.
    `audience` String DEFAULT '',
    -- Page 0 only: the call that makes the result again.
    `call` String DEFAULT '' CODEC(ZSTD(3)),
    -- JSON [[name, type], ...]
    `columns` String,
    -- JSON array of the page's whole rows.
    `rows` String CODEC(ZSTD(3)),
    `first_row` UInt64,
    `row_count` UInt32,
    -- Every row of the result, or the proven lower bound when total_exact is 0.
    `rows_total` UInt64,
    `total_exact` UInt8,
    -- Bytes of row JSON on the page.
    `bytes` UInt64,
    `created_at` DateTime64(3) DEFAULT now64(3),
    `expires_at` DateTime64(3),
    INDEX handle_bloom_idx handle_id TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX actor_bloom_idx actor TYPE bloom_filter(0.01) GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toStartOfHour(expires_at)
ORDER BY (org, namespace, handle_id, page)
TTL toDateTime(expires_at) + INTERVAL 900 SECOND DELETE
SETTINGS ttl_only_drop_parts = 1, merge_with_ttl_timeout = 900, non_replicated_deduplication_window = 1000;
