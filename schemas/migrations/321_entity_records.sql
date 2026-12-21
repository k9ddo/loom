-- Entity records: the identity rows of a namespace's entity kinds
-- (docs/architecture/entity-identity.md#entity-kinds-and-records). A kind is an accepted
-- entity_type ontology row whose `entity_spec` holds its spec (JSON, '' on every other
-- row). A record holds the kind's declared identity attributes only; each match-key value
-- is stored as a keyed hash under the deployment's entity hash key, never in clear. One
-- origin (a catalogue or an identity stream) owns each key. A version is nanoseconds;
-- reads take FINAL. A namespace erasure deletes the namespace's rows with a lightweight
-- delete. No record or spec is written until every live replica runs this file
-- (`entity_kinds.ENTITY_RECORDS_MIGRATION`).
CREATE TABLE IF NOT EXISTS loom.entity_records
(
    `org` LowCardinality(String),
    `namespace` LowCardinality(String),
    `agent` LowCardinality(String) DEFAULT '-',
    `user_id` String DEFAULT '-',
    `session_id` String DEFAULT '-',
    `actor` LowCardinality(String) DEFAULT '',
    `source_class` LowCardinality(String) DEFAULT '',
    `kind` LowCardinality(String),
    `key` String,
    -- 'catalog:<source_name>/<operation>' or 'stream:<source_name>': the one origin that owns the key
    `origin` LowCardinality(String),
    `partition` String DEFAULT '',
    `names` Array(String) DEFAULT [],
    -- blocking keys of `names` (entity_blocking.name_keys), never resolved strongly
    `name_keys` Array(String) DEFAULT [],
    -- declared alias values, canonical addresses; mirrored as record-owned address_aliases rows
    `aliases` Array(String) DEFAULT [],
    -- '<name>:<keyed hash>' per verified match-key value; no plain value is stored
    `match_keys` Array(String) DEFAULT [],
    -- the keyed person key of each contact value, for the person erasure predicate
    `person_keys` Array(String) DEFAULT [],
    -- declared identity attributes only (the kind's identity_attributes and context)
    `attributes` Map(LowCardinality(String), String) DEFAULT map(),
    `state` Enum8('live' = 1, 'retired' = 2) DEFAULT 'live',
    `retired_at` Nullable(DateTime64(3, 'UTC')) DEFAULT NULL,
    `first_seen` DateTime64(3, 'UTC') DEFAULT now64(3),
    -- the write that last changed the row
    `last_seen` DateTime64(3, 'UTC') DEFAULT now64(3),
    -- sha256 of the identity content, first 16 hex; a write stores only rows whose digest changed
    `digest` String DEFAULT '',
    `version` UInt64 DEFAULT toUInt64(toUnixTimestamp64Nano(now64(9))),
    INDEX idx_name_keys name_keys TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_match_keys match_keys TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_person_keys person_keys TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_version version TYPE minmax GRANULARITY 1
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (org, namespace, kind, key)
SETTINGS index_granularity = 1024, non_replicated_deduplication_window = 1000;

ALTER TABLE loom.namespace_ontology ADD COLUMN IF NOT EXISTS `entity_spec` String DEFAULT '';

-- The deployment's entity hash key, sealed under the root secret
-- (docs/architecture/entity-identity.md#the-entity-hash-key). One row, drawn once under a
-- cluster lease; a root-secret rotation reseals it and never changes it.
CREATE TABLE IF NOT EXISTS loom.entity_hash_key
(
    `id` UInt8 DEFAULT 0,
    `sealed` String,
    `version` UInt64,
    `created_at` DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(version)
ORDER BY id
SETTINGS non_replicated_deduplication_window = 1000, index_granularity = 8192;
