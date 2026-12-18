-- What `loom deployment move` records (docs/architecture/deployment-moves.md). No memory
-- content: table, partition and part names, row counts, hashes, and where a deployment
-- moved from and to, never a password.
--
-- move_partitions, in the target's ClickHouse: each source partition the move copied and
-- verified, with the sha256 of the source's active part names at its read. A later run of
-- the same move copies again only a partition whose part set changed, so a stopped run
-- resumes and a pass made while the source served leaves the cutover only what changed.
-- An absorb's record also holds one row of table '' (partition `orgs`) whose
-- `source_parts` lists, as JSON, the orgs its passes copied rows of.
CREATE TABLE IF NOT EXISTS loom.move_partitions
(
    `move_id` String,
    `table_name` String,
    `partition_id` String,
    `source_parts` String,
    `rows` UInt64,
    -- the sum of cityHash64 over the partition's stored columns; 0 where it was counted only
    `checksum` UInt64,
    `copied_at` DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(copied_at)
ORDER BY (move_id, table_name, partition_id)
SETTINGS non_replicated_deduplication_window = 1000;

-- deployment_moves, in each store a move takes part in: role 'target' in the store the
-- deployment moved into, role 'source' in the one it left. A source row in state 'moved'
-- keeps a process from serving the source's stale copy until `loom deployment move
-- --release-source` sets it 'released'.
CREATE TABLE IF NOT EXISTS loom.deployment_moves
(
    `move_id` String,
    -- source | target
    `role` LowCardinality(String),
    `source` String,
    `target` String,
    -- lite | clickhouse | clickhouse+postgres
    `from_shape` LowCardinality(String),
    `to_shape` LowCardinality(String),
    -- copying | copied | moved | released
    `state` LowCardinality(String),
    `started_at` DateTime64(3, 'UTC'),
    `updated_at` DateTime64(3, 'UTC'),
    `actor` String DEFAULT ''
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (move_id, role)
SETTINGS non_replicated_deduplication_window = 1000;

-- An absorb a platform admin queues with `instance.absorb`, run by the instance_transfers
-- worker: `source` holds the source deployment's addresses and whether the pass runs while
-- it serves (JSON, never a password); `sealed` its passwords and root secret, sealed with
-- this deployment's root secret, cleared once the pass ends, fails or is deleted.
ALTER TABLE loom.instance_transfers ADD COLUMN IF NOT EXISTS source String DEFAULT '';
ALTER TABLE loom.instance_transfers ADD COLUMN IF NOT EXISTS sealed String DEFAULT '';
