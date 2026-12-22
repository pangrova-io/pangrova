-- A dataset definition owns a retained logical source. Materialization is an
-- explicit strategy, not a prerequisite for a versioned snapshot read.
-- Existing metadata-only versions remain metadata-only until explicitly rebuilt.
ALTER TABLE training_dataset_versions DROP CONSTRAINT chk_training_dataset_split_kind;
ALTER TABLE training_dataset_versions ADD CONSTRAINT chk_training_dataset_split_kind
    CHECK (split_kind IN ('RANDOM', 'TEMPORAL', 'ENTITY', 'ALL'));

CREATE TABLE training_dataset_lifecycle (
    tenant_id                 VARCHAR(255) NOT NULL,
    catalog_name              VARCHAR(255) NOT NULL,
    schema_name               VARCHAR(255) NOT NULL,
    dataset_name              VARCHAR(255) NOT NULL,
    version                   BIGINT NOT NULL,
    source_id                 VARCHAR(2048) NOT NULL,
    source_snapshot           VARCHAR(1024) NOT NULL,
    source_format             VARCHAR(64) NOT NULL,
    source_uuid               VARCHAR(512) NOT NULL,
    source_location           VARCHAR(2048) NOT NULL,
    source_schema_fingerprint VARCHAR(512) NOT NULL,
    source_catalog_sha256     VARCHAR(64),
    read_strategy             VARCHAR(16) NOT NULL DEFAULT 'MATERIALIZED',
    columns_json              JSONB NOT NULL,
    output_schema_bytes       BYTEA NOT NULL,
    output_schema_sha256      VARCHAR(64) NOT NULL,
    retention_until           TIMESTAMPTZ(6) NOT NULL,
    state                     VARCHAR(24) NOT NULL DEFAULT 'DEFINED',
    pin_owner                 VARCHAR(256) NOT NULL,
    pin_state                 VARCHAR(24) NOT NULL DEFAULT 'ABSENT',
    publication_principal     VARCHAR(512),
    authorization_scope_bytes BYTEA,
    artifact_id               VARCHAR(1024),
    generation                VARCHAR(128),
    job_id                    VARCHAR(2048),
    storage_authority_bytes   BYTEA,
    manifest_sha256           VARCHAR(64),
    manifest_schema_sha256    VARCHAR(64),
    manifest_row_count        BIGINT,
    manifest_object_count     BIGINT,
    manifest_total_bytes      BIGINT,
    published_at              TIMESTAMPTZ(6),
    snapshot_manifest_sha256  VARCHAR(64),
    snapshot_source_identity  VARCHAR(2048),
    snapshot_published_at     TIMESTAMPTZ(6),
    updated_at                TIMESTAMPTZ(6) NOT NULL,
    cleanup_retry_at          TIMESTAMPTZ(6),
    publication_retry_at      TIMESTAMPTZ(6),
    PRIMARY KEY (tenant_id, catalog_name, schema_name, dataset_name, version),
    FOREIGN KEY (tenant_id, catalog_name, schema_name, dataset_name, version)
        REFERENCES training_dataset_versions(tenant_id, catalog_name, schema_name, dataset_name, version),
    UNIQUE (tenant_id, pin_owner),
    UNIQUE (tenant_id, job_id),
    UNIQUE (tenant_id, artifact_id, generation),
    CHECK (source_id <> '' AND source_snapshot <> '' AND source_format <> ''
        AND source_uuid <> '' AND source_location <> '' AND source_schema_fingerprint <> ''),
    CHECK (jsonb_typeof(columns_json) = 'array' AND jsonb_array_length(columns_json) > 0),
    CHECK (octet_length(output_schema_bytes) > 0 AND output_schema_sha256 ~ '^[0-9a-f]{64}$'),
    CHECK (state IN ('DEFINED', 'PUBLISHING', 'PUBLISHED', 'FAILED', 'RETIRING', 'RETIRED')),
    CHECK (pin_state IN ('ABSENT', 'INTENDED', 'PINNED', 'RELEASING', 'RELEASED')),
    CHECK ((publication_principal IS NULL) = (authorization_scope_bytes IS NULL)),
    CHECK (authorization_scope_bytes IS NULL OR octet_length(authorization_scope_bytes) > 0),
    CHECK ((artifact_id IS NULL AND generation IS NULL AND job_id IS NULL AND storage_authority_bytes IS NULL)
        OR (artifact_id IS NOT NULL AND generation IS NOT NULL AND job_id IS NOT NULL
            AND storage_authority_bytes IS NOT NULL AND octet_length(storage_authority_bytes) > 0)),
    CHECK (state <> 'DEFINED' OR (pin_state = 'ABSENT' AND publication_principal IS NULL AND job_id IS NULL)),
    CHECK (pin_state = 'ABSENT' OR publication_principal IS NOT NULL),
    CHECK (read_strategy IN ('SNAPSHOT', 'MATERIALIZED')),
    CHECK (source_catalog_sha256 IS NULL OR source_catalog_sha256 ~ '^[0-9a-f]{64}$'),
    CHECK (read_strategy <> 'SNAPSHOT' OR (source_catalog_sha256 IS NOT NULL AND job_id IS NULL
        AND manifest_sha256 IS NULL)),
    CHECK ((snapshot_manifest_sha256 IS NULL AND snapshot_source_identity IS NULL AND snapshot_published_at IS NULL)
        OR (read_strategy='SNAPSHOT' AND snapshot_manifest_sha256 IS NOT NULL AND snapshot_manifest_sha256 ~ '^[0-9a-f]{64}$'
            AND snapshot_source_identity IS NOT NULL AND snapshot_source_identity <> ''
            AND snapshot_published_at IS NOT NULL)),
    CHECK (state <> 'PUBLISHED' OR (pin_state = 'PINNED' AND (
        (read_strategy='MATERIALIZED' AND job_id IS NOT NULL AND manifest_sha256 IS NOT NULL AND published_at IS NOT NULL)
        OR (read_strategy='SNAPSHOT' AND snapshot_manifest_sha256 IS NOT NULL AND snapshot_published_at IS NOT NULL)))),

    CHECK ((manifest_sha256 IS NULL AND manifest_schema_sha256 IS NULL AND manifest_row_count IS NULL
        AND manifest_object_count IS NULL AND manifest_total_bytes IS NULL AND published_at IS NULL)
        OR (manifest_sha256 IS NOT NULL AND manifest_schema_sha256 IS NOT NULL
        AND manifest_row_count IS NOT NULL AND manifest_object_count IS NOT NULL AND manifest_total_bytes IS NOT NULL
        AND manifest_sha256 ~ '^[0-9a-f]{64}$' AND manifest_schema_sha256 ~ '^[0-9a-f]{64}$'
        AND manifest_row_count >= 0 AND manifest_object_count >= 0 AND manifest_total_bytes >= 0
        AND published_at IS NOT NULL)),
    CHECK (state <> 'RETIRED' OR pin_state IN ('ABSENT', 'RELEASED'))
);

CREATE TABLE training_dataset_read_leases (
    tenant_id         VARCHAR(255) NOT NULL,
    read_id           VARCHAR(255) NOT NULL,
    catalog_name      VARCHAR(255) NOT NULL,
    schema_name       VARCHAR(255) NOT NULL,
    dataset_name      VARCHAR(255) NOT NULL,
    version           BIGINT NOT NULL,
    generation        VARCHAR(128),
    read_strategy     VARCHAR(16) NOT NULL DEFAULT 'MATERIALIZED',
    manifest_sha256   VARCHAR(64) NOT NULL,
    principal         VARCHAR(512) NOT NULL,
    range_start       BIGINT,
    range_stop        BIGINT,
    projection_json   JSONB NOT NULL,
    state             VARCHAR(16) NOT NULL DEFAULT 'PREPARING',
    worker_id         VARCHAR(255),
    worker_incarnation VARCHAR(255),
    owner_id          VARCHAR(128) NOT NULL,
    owner_incarnation VARCHAR(64) NOT NULL,
    owner_fence       BIGINT NOT NULL,
    expires_at        TIMESTAMPTZ(6) NOT NULL,
    created_at        TIMESTAMPTZ(6) NOT NULL,
    updated_at        TIMESTAMPTZ(6) NOT NULL,
    drained_at        TIMESTAMPTZ(6),
    PRIMARY KEY (tenant_id, read_id),
    UNIQUE (read_id),
    FOREIGN KEY (tenant_id, catalog_name, schema_name, dataset_name, version)
        REFERENCES training_dataset_lifecycle(tenant_id, catalog_name, schema_name, dataset_name, version),
    CHECK (manifest_sha256 ~ '^[0-9a-f]{64}$'),
    CHECK ((read_strategy='MATERIALIZED' AND generation IS NOT NULL AND range_start IS NOT NULL
            AND range_stop IS NOT NULL AND range_start >= 0 AND range_stop >= range_start
            AND worker_id IS NOT NULL AND worker_incarnation IS NOT NULL)
        OR (read_strategy='SNAPSHOT' AND generation IS NULL AND range_start IS NULL AND range_stop IS NULL
            AND worker_id IS NULL AND worker_incarnation IS NULL)),
    CHECK (jsonb_typeof(projection_json) = 'array' AND jsonb_array_length(projection_json) > 0),
    CHECK (state IN ('PREPARING', 'ACTIVE', 'CLOSING', 'DRAINED')),
    CHECK ((worker_id IS NULL) = (worker_incarnation IS NULL)),
    CHECK (owner_fence > 0 AND expires_at > created_at),
    CHECK ((state = 'DRAINED') = (drained_at IS NOT NULL))
);

CREATE INDEX idx_training_dataset_retention
    ON training_dataset_lifecycle(state, retention_until);
CREATE INDEX idx_training_dataset_publication_due
    ON training_dataset_lifecycle(publication_retry_at,updated_at)
    WHERE state='PUBLISHING' AND job_id IS NOT NULL;
CREATE INDEX idx_training_dataset_live_reads
    ON training_dataset_read_leases(tenant_id, catalog_name, schema_name, dataset_name, version)
    WHERE state <> 'DRAINED';

-- Only a successful exact backend write response may populate the version. Historical rows and
-- stores without immutable version receipts remain unreclaimable until independently resolved.
ALTER TABLE artifact_build_outputs ADD COLUMN s3_version_id TEXT
    CHECK (s3_version_id IS NULL OR
           (opaque_uri LIKE 's3://%' AND octet_length(s3_version_id) BETWEEN 1 AND 1024 AND s3_version_id <> 'null'));

-- Exact version deletion is independently acknowledged; it does not mutate the manifest identity.
ALTER TABLE artifact_build_outputs ADD COLUMN training_reclaimed_at TIMESTAMPTZ(6);
ALTER TABLE artifact_build_outputs ADD CONSTRAINT chk_training_artifact_reclaim_receipt
    CHECK (training_reclaimed_at IS NULL OR s3_version_id IS NOT NULL);
CREATE VIEW training_dataset_cleanup_holds AS
SELECT d.tenant_id,d.catalog_name,d.schema_name,d.dataset_name,d.version,
       CASE WHEN d.pin_state='INTENDED' THEN 'AMBIGUOUS_SOURCE_PIN_INTENT'
            WHEN d.pin_state<>'RELEASED' THEN 'SOURCE_OR_EXECUTION_NOT_DRAINED'
            WHEN EXISTS (SELECT 1 FROM artifact_build_outputs o
                WHERE o.tenant_id=d.tenant_id AND o.job_id=d.job_id AND o.training_reclaimed_at IS NULL
                  AND o.s3_version_id IS NULL) THEN 'MISSING_STORAGE_GENERATION'
            WHEN EXISTS (SELECT 1 FROM artifact_build_pages p WHERE p.tenant_id=d.tenant_id
                AND p.job_id=d.job_id AND p.attempt_id>=0 AND (p.state<>'SUCCEEDED' OR p.attempt_id>0))
                THEN 'UNPROVEN_PRIOR_ARTIFACT_ATTEMPT'
            ELSE 'EXACT_RECLAIM_PENDING' END AS reason
FROM training_dataset_lifecycle d
WHERE d.state='RETIRING';
