-- loom.knowledge_catalog_index: one line of at most 300 characters per catalogue card and
-- its vector (docs/features/knowledge.md, Catalogue hits): a source's, and each item's of a
-- source shown to every reader of its namespace. The `catalog` section of search.query
-- ranks the lines, and checks each card it serves against the catalogue as the caller
-- reads it, so a line grants no access. An item of a mirrored source gets no line: its
-- name comes from its mirror, and nothing of a mirror is written or embedded outside it.
-- Nor does a channel of a Slack source that reads private channels, which list and
-- inspect show to the namespace's admins alone.
-- Derived from the registry and the cards, and rebuilt by `catalog_section.refresh_index`,
-- which re-embeds only a line whose text, model or vector width changed and writes a
-- removed card as a tombstone (`removed`, no line, no vector) that it deletes 30 days
-- later; no TTL, since a TTL merge could drop a tombstone's part while an older line stays
-- in another. Written only once every live replica runs this migration, so every build
-- that erases a namespace deletes its rows. Configured names and admin text, no memory
-- content.
CREATE TABLE IF NOT EXISTS loom.knowledge_catalog_index
(
    `org` LowCardinality(String),
    `namespace` LowCardinality(String),
    -- source | item | repository_set | registration | operation | composite
    `card_type` LowCardinality(String),
    -- '<card>', or '<card>/<item key>' for an item's line: <card> names the card a hit fetches
    `card_key` String,
    -- The card's display name, which a query naming it exactly matches.
    `name` String DEFAULT '',
    `agent` LowCardinality(String) DEFAULT '-',
    `user_id` String DEFAULT '-',
    `session_id` String DEFAULT '-',
    `source_id` String DEFAULT '',
    `item_key` String DEFAULT '',
    `line` String DEFAULT '',
    `line_sha256` String DEFAULT '',
    `model` LowCardinality(String) DEFAULT '',
    -- Two bytes a dimension, as Loom's other vectors: a search reads the vector of every
    -- live line of its namespaces.
    `embedding` Array(BFloat16) CODEC(NONE),
    `removed` Bool DEFAULT false,
    `written_at` DateTime64(3, 'UTC') DEFAULT now64(3),
    `version` UInt64 DEFAULT toUInt64(toUnixTimestamp64Nano(now64(9)))
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (org, namespace, card_type, card_key)
SETTINGS index_granularity = 256, non_replicated_deduplication_window = 1000;
