-- A logical shuffle object and a physical PUT are separate identities. A lost reply
-- can leave multiple physical candidates, but not multiple published winners.
-- Submissions outlive write windows and allocations: never cascade away an unknown
-- or unpublished object before its exact provider disposition has been established.
CREATE TABLE shuffle_object_submission (
    submission_id UUID PRIMARY KEY,
    reservation_id UUID NOT NULL,
    -- Settlement can remove the reservation and terminal cleanup can remove the
    -- allocation. Keep the exact issuing authority on each surviving submission.
    allocation_incarnation UUID NOT NULL,
    query_id VARCHAR(512) NOT NULL,
    writer_id VARCHAR(512) NOT NULL,
    writer_incarnation VARCHAR(512) NOT NULL,
    writer_fence BIGINT NOT NULL CHECK (writer_fence > 0),
    shuffle_id VARCHAR(128) NOT NULL,
    logical_key VARCHAR(2048) NOT NULL,
    physical_key VARCHAR(2048) NOT NULL,
    provider VARCHAR(8) NOT NULL CHECK (provider IN ('S3','OSS')),
    scope_sha256 VARCHAR(64) NOT NULL CHECK (scope_sha256 ~ '^[0-9a-f]{64}$'),
    size_bytes BIGINT NOT NULL CHECK (size_bytes >= 0),
    sha256 VARCHAR(64) NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    stage VARCHAR(16) NOT NULL DEFAULT 'RESERVED'
        CHECK (stage IN ('RESERVED','SUBMITTED','ACKNOWLEDGED','PUBLISHED','SUPERSEDED')),
    version_id TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CHECK ((stage IN ('RESERVED','SUBMITTED')) = (version_id IS NULL)),
    CHECK (version_id IS NULL OR (btrim(version_id) <> '' AND version_id <> 'null')),
    UNIQUE (scope_sha256, physical_key),
    UNIQUE (shuffle_id,logical_key,submission_id)
);
CREATE INDEX shuffle_object_submission_retained ON shuffle_object_submission(allocation_incarnation,stage,submission_id);
CREATE TABLE shuffle_object_publication (
    shuffle_id VARCHAR(128) NOT NULL REFERENCES shuffle_allocation(shuffle_id) ON DELETE CASCADE,
    logical_key VARCHAR(2048) NOT NULL,
    submission_id UUID NOT NULL UNIQUE,
    PRIMARY KEY (shuffle_id,logical_key),
    FOREIGN KEY (shuffle_id,logical_key,submission_id)
        REFERENCES shuffle_object_submission(shuffle_id,logical_key,submission_id)
);
-- An old V15 reservation may finish via the legacy S3 path only; never invent
-- a new upload deadline for an in-flight historical reservation during upgrade.
ALTER TABLE shuffle_allocation ADD COLUMN allocation_incarnation UUID;
-- A volatile default on ADD COLUMN would rewrite every legacy allocation at upgrade.
-- Existing live allocations finish on V15 semantics; only newly issued ones support V16.
ALTER TABLE shuffle_allocation ALTER COLUMN allocation_incarnation SET DEFAULT gen_random_uuid();
CREATE UNIQUE INDEX shuffle_allocation_incarnation ON shuffle_allocation(allocation_incarnation)
    WHERE allocation_incarnation IS NOT NULL;
ALTER TABLE shuffle_write_intent
    ADD COLUMN admission_until TIMESTAMPTZ,
    ADD COLUMN admission_allocation UUID,
    ADD COLUMN admission_owner VARCHAR(512),
    ADD COLUMN admission_incarnation VARCHAR(512),
    ADD COLUMN admission_fence BIGINT,
    ADD CONSTRAINT shuffle_admission_identity_complete CHECK (
        (admission_until IS NULL AND admission_allocation IS NULL AND admission_owner IS NULL
            AND admission_incarnation IS NULL AND admission_fence IS NULL) OR
        (admission_until IS NOT NULL AND admission_allocation IS NOT NULL AND admission_owner IS NOT NULL
            AND admission_incarnation IS NOT NULL AND admission_fence IS NOT NULL AND admission_fence > 0)
    );
CREATE TABLE shuffle_reserved_route (
    shuffle_id VARCHAR(128) PRIMARY KEY REFERENCES shuffle_allocation(shuffle_id) ON DELETE CASCADE,
    provider VARCHAR(8) NOT NULL CHECK (provider IN ('S3','OSS')),
    scope_sha256 VARCHAR(64) NOT NULL CHECK (scope_sha256 ~ '^[0-9a-f]{64}$')
);
