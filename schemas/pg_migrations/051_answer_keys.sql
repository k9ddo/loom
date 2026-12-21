-- The key an org's replay answers (`loom.idempotency.response_body`) are sealed under
-- (docs/architecture/storage-authority.md, "Content keys"): one per org at a time, made by
-- Postgres when a store finds none. The erasure that removes the org's answers deletes it
-- and rewrites this table, a row per org, so the next store makes another. Keyed by the
-- caller's token org, as `loom.idempotency` is. No content.
CREATE TABLE IF NOT EXISTS loom.answer_keys (
    org text COLLATE "C" PRIMARY KEY,
    key bytea NOT NULL CHECK (octet_length(key) = 32)
);

-- The last rewrite of this table is part 64 of `loom.content_key_rewrites`, one past the
-- key partitions' 0 to 63.
ALTER TABLE loom.content_key_rewrites DROP CONSTRAINT IF EXISTS content_key_rewrites_part_check;
ALTER TABLE loom.content_key_rewrites ADD CONSTRAINT content_key_rewrites_part_check
    CHECK (part >= 0 AND part <= 64);
