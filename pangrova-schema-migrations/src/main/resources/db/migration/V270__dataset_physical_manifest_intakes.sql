-- A private, leased build attempt. Nothing here is a read grant or a published physical manifest.
-- Intake segments commit independently. The existing V253 page/header seal is the only read authority.
CREATE TABLE dataset_physical_manifest_intakes (
    tenant_id VARCHAR(255) NOT NULL, catalog_name VARCHAR(255) NOT NULL,
    schema_name VARCHAR(255) NOT NULL, dataset_name VARCHAR(255) NOT NULL, version BIGINT NOT NULL,
    build_id VARCHAR(36) NOT NULL UNIQUE,
    logical_manifest_sha256 VARCHAR(64) NOT NULL CHECK (logical_manifest_sha256 ~ '^[0-9a-f]{64}$'),
    storage_scope_sha256 VARCHAR(64) NOT NULL CHECK (storage_scope_sha256 ~ '^[0-9a-f]{64}$'),
    lease_until TIMESTAMPTZ(6) NOT NULL,
    frozen BOOLEAN NOT NULL DEFAULT FALSE,
    segment_count INTEGER NOT NULL DEFAULT 0,
    member_count INTEGER NOT NULL DEFAULT 0 CHECK (member_count BETWEEN 0 AND 100000),
    retained_bytes BIGINT NOT NULL DEFAULT 0 CHECK (retained_bytes BETWEEN 0 AND 67108864),
    CHECK (segment_count BETWEEN 0 AND member_count),
    PRIMARY KEY (tenant_id,catalog_name,schema_name,dataset_name,version),
    FOREIGN KEY (tenant_id,catalog_name,schema_name,dataset_name,version)
        REFERENCES training_dataset_lifecycle(tenant_id,catalog_name,schema_name,dataset_name,version)
);
CREATE INDEX dataset_physical_manifest_intake_expiry ON dataset_physical_manifest_intakes(lease_until,build_id);

CREATE TABLE dataset_physical_manifest_intake_members (
    build_id VARCHAR(36) NOT NULL REFERENCES dataset_physical_manifest_intakes(build_id) ON DELETE CASCADE,
    member_id VARCHAR(64) COLLATE "C" NOT NULL CHECK (member_id ~ '^[0-9a-f]{64}$'),
    object_key TEXT COLLATE "C" NOT NULL, object_version TEXT COLLATE "C" NOT NULL,
    data_object_id TEXT NOT NULL, split_base64 TEXT NOT NULL
        CHECK (octet_length(split_base64) BETWEEN 1 AND 349528),
    split_sha256 VARCHAR(64) NOT NULL CHECK (split_sha256 ~ '^[0-9a-f]{64}$'),
    retained_bytes BIGINT NOT NULL CHECK (retained_bytes BETWEEN 1 AND 1048576),
    PRIMARY KEY (build_id,member_id),
    UNIQUE (build_id,object_key,object_version)
);

-- Retiring the published logical Dataset invalidates incomplete locator preparation.
-- Staging metadata owns no storage: discarding it never releases retained source holds.
CREATE FUNCTION dataset_discard_physical_manifest_intake() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state IS DISTINCT FROM 'PUBLISHED' OR NEW.pin_state IS DISTINCT FROM 'PINNED' THEN
        DELETE FROM dataset_physical_manifest_intakes WHERE
            (tenant_id,catalog_name,schema_name,dataset_name,version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER dataset_physical_manifest_intake_retirement
    AFTER UPDATE OF state,pin_state ON training_dataset_lifecycle
    FOR EACH ROW EXECUTE FUNCTION dataset_discard_physical_manifest_intake();
