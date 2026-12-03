-- Atomically committed with the exact training publication. NULL represents a
-- pre-index publication only; repair is a full canonical validation, never a read fallback.
ALTER TABLE training_dataset_lifecycle ADD COLUMN range_index_root VARCHAR(64);
ALTER TABLE training_dataset_lifecycle ADD COLUMN range_index_segments INTEGER;
ALTER TABLE training_dataset_lifecycle ADD CONSTRAINT chk_training_range_index
    CHECK ((range_index_root IS NULL AND range_index_segments IS NULL) OR
        (range_index_root IS NOT NULL AND range_index_segments IS NOT NULL AND range_index_root ~ '^[0-9a-f]{64}$' AND range_index_segments BETWEEN 0 AND 65536
         AND manifest_sha256 IS NOT NULL AND range_index_segments <= manifest_object_count
         AND (range_index_segments = 0) = (manifest_row_count = 0)));

CREATE TABLE training_dataset_read_segments (
    tenant_id VARCHAR(255) NOT NULL,
    job_id VARCHAR(2048) NOT NULL,
    segment_index INTEGER NOT NULL CHECK (segment_index BETWEEN 0 AND 65535),
    row_start BIGINT NOT NULL CHECK (row_start >= 0),
    row_stop BIGINT NOT NULL CHECK (row_stop > row_start),
    page_id VARCHAR(255) NOT NULL,
    object_id VARCHAR(255) NOT NULL,
    merkle_proof BYTEA NOT NULL CHECK (octet_length(merkle_proof) <= 512 AND octet_length(merkle_proof) % 32 = 0),
    PRIMARY KEY (tenant_id, job_id, row_stop),
    UNIQUE (tenant_id, job_id, segment_index),
    FOREIGN KEY (tenant_id, job_id) REFERENCES training_dataset_lifecycle(tenant_id, job_id)
);
