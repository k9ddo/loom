-- The failure class of a failed knowledge ingestion job: item (its own failure) or
-- dependency (an embedder, extractor or store that did not answer while it was charged;
-- docs/architecture/failure-and-recovery.md). '' on a job that did not fail and on rows
-- written before it, read as item.
ALTER TABLE loom.knowledge_ingestions
    ADD COLUMN IF NOT EXISTS failure_class LowCardinality(String) DEFAULT '' AFTER error_message;
