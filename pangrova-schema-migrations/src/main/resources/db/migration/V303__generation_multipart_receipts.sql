-- Private original-provider evidence is not a completed generation output.
-- Keep the exact attempt and all part acknowledgements independently of its mutable page cursor.
CREATE TABLE artifact_multipart_transfers (
    tenant_id VARCHAR(255) NOT NULL,
    job_id VARCHAR(255) NOT NULL,
    page_id VARCHAR(255) NOT NULL,
    fencing_token BIGINT NOT NULL CHECK (fencing_token > 0),
    object_ordinal INT NOT NULL CHECK (object_ordinal >= 0 AND object_ordinal < 1024),
    attempt_id INT NOT NULL CHECK (attempt_id >= 0),
    owner_epoch BIGINT NOT NULL CHECK (owner_epoch > 0),
    execution_owner_id VARCHAR(128) NOT NULL,
    execution_owner_incarnation VARCHAR(64) NOT NULL,
    execution_owner_token BIGINT NOT NULL CHECK (execution_owner_token > 0),
    target_uri VARCHAR(2048) NOT NULL,
    content_sha256 VARCHAR(64) NOT NULL CHECK (content_sha256 ~ '^[a-fA-F0-9]{64}$'),
    size_bytes BIGINT NOT NULL CHECK (size_bytes > 8388608 AND size_bytes <= 83886080000),
    phase VARCHAR(16) NOT NULL CHECK (phase IN ('RESERVED','INITIATING','UPLOADING','PART_ISSUED',
        'COMPLETING','COMPLETED','ABORTING','ABORTED')),
    upload_id VARCHAR(1024),
    acknowledged_parts INT NOT NULL DEFAULT 0 CHECK (acknowledged_parts >= 0
        AND acknowledged_parts <= (size_bytes - 1) / 8388608 + 1),
    version_id VARCHAR(1024),
    completion_etag VARCHAR(1024),
    updated_at TIMESTAMPTZ(6) NOT NULL,
    PRIMARY KEY (tenant_id, job_id, page_id, fencing_token, object_ordinal),
    FOREIGN KEY (tenant_id, job_id, page_id) REFERENCES artifact_build_pages(tenant_id, job_id, page_id),
    CHECK ((phase IN ('RESERVED','INITIATING') AND upload_id IS NULL AND acknowledged_parts = 0)
        OR (phase NOT IN ('RESERVED','INITIATING') AND upload_id IS NOT NULL)),
    CHECK ((phase = 'COMPLETED' AND version_id IS NOT NULL AND completion_etag IS NOT NULL
        AND acknowledged_parts = (size_bytes - 1) / 8388608 + 1)
        OR (phase <> 'COMPLETED' AND version_id IS NULL AND completion_etag IS NULL))
);

CREATE TABLE artifact_multipart_parts (
    tenant_id VARCHAR(255) NOT NULL,
    job_id VARCHAR(255) NOT NULL,
    page_id VARCHAR(255) NOT NULL,
    fencing_token BIGINT NOT NULL,
    object_ordinal INT NOT NULL,
    part_number INT NOT NULL CHECK (part_number > 0 AND part_number <= 10000),
    size_bytes BIGINT NOT NULL CHECK (size_bytes > 0 AND size_bytes <= 8388608),
    etag VARCHAR(1024) NOT NULL,
    PRIMARY KEY (tenant_id, job_id, page_id, fencing_token, object_ordinal, part_number),
    FOREIGN KEY (tenant_id, job_id, page_id, fencing_token, object_ordinal)
        REFERENCES artifact_multipart_transfers(tenant_id, job_id, page_id, fencing_token, object_ordinal)
);
