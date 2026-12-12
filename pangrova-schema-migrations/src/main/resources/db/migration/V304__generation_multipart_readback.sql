-- An original COMPLETE response alone is not independent exact-data verification.
ALTER TABLE artifact_multipart_transfers
    ADD COLUMN readback_provider VARCHAR(16),
    ADD COLUMN readback_scope_sha256 VARCHAR(64),
    ADD COLUMN readback_object_key VARCHAR(1024),
    ADD COLUMN readback_sha256 VARCHAR(64),
    ADD COLUMN readback_at TIMESTAMPTZ(6),
    ADD CONSTRAINT chk_artifact_multipart_readback CHECK (
        (readback_provider IS NULL AND readback_scope_sha256 IS NULL
            AND readback_object_key IS NULL AND readback_sha256 IS NULL AND readback_at IS NULL)
        OR (phase = 'COMPLETED' AND readback_provider IS NOT NULL AND readback_provider IN ('S3','OSS')
            AND readback_scope_sha256 IS NOT NULL AND readback_scope_sha256 ~ '^[a-fA-F0-9]{64}$'
            AND readback_object_key IS NOT NULL AND readback_object_key <> ''
            AND readback_sha256 IS NOT NULL AND readback_sha256 = content_sha256
            AND readback_at IS NOT NULL));
