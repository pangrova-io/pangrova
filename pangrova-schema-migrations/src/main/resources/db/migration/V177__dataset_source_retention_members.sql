-- Qualifying a source version requires a connector-owned immutable read identity and an exact hold owner.
-- Legacy rows deliberately have zero member records; never backfill a fictitious source manifest.
CREATE TABLE dataset_source_retention_members (
    tenant_id VARCHAR(255) NOT NULL, catalog_name VARCHAR(255) NOT NULL,
    schema_name VARCHAR(255) NOT NULL, dataset_name VARCHAR(255) NOT NULL, version BIGINT NOT NULL,
    ordinal SMALLINT NOT NULL CHECK (ordinal BETWEEN 0 AND 15),
    source_id VARCHAR(2048) NOT NULL, source_snapshot VARCHAR(1024) NOT NULL,
    source_format VARCHAR(64) NOT NULL, source_uuid VARCHAR(1024) NOT NULL,
    source_location TEXT NOT NULL, source_schema_fingerprint TEXT NOT NULL,
    source_catalog_sha256 VARCHAR(64) NOT NULL CHECK (source_catalog_sha256 ~ '^[0-9a-f]{64}$'),
    source_identity VARCHAR(2048) NOT NULL CHECK (length(source_identity)>0),
    pin_owner VARCHAR(2048) NOT NULL CHECK (length(pin_owner)>0),
    pin_state VARCHAR(16) NOT NULL CHECK (pin_state IN ('ABSENT','INTENDED','PINNED','RELEASING','RELEASED')),
    PRIMARY KEY (tenant_id,catalog_name,schema_name,dataset_name,version,ordinal),
    UNIQUE (tenant_id,catalog_name,schema_name,dataset_name,version,source_id),
    UNIQUE (tenant_id,pin_owner),
    FOREIGN KEY (tenant_id,catalog_name,schema_name,dataset_name,version)
        REFERENCES training_dataset_lifecycle(tenant_id,catalog_name,schema_name,dataset_name,version)
);

-- An old coordinator may know only the scalar source. Never let it pretend to pin, publish or release
-- a multi-member definition. Legacy versions remain unchanged, and a single member mirrors the scalar
-- lifecycle in the same transaction for rolling upgrades. Future multi-source SQL needs a separately
-- qualified per-source read fence before the publication barrier can be relaxed.
CREATE FUNCTION dataset_guard_retention_members() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE member_count INTEGER; confirmed_count INTEGER; released_count INTEGER; intended_count INTEGER;
BEGIN
    SELECT count(*), count(*) FILTER (WHERE pin_state='PINNED'), count(*) FILTER (WHERE pin_state='RELEASED'),
           count(*) FILTER (WHERE pin_state='INTENDED')
        INTO member_count,confirmed_count,released_count,intended_count FROM dataset_source_retention_members
        WHERE (tenant_id,catalog_name,schema_name,dataset_name,version)=
              (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    IF member_count=1 THEN
        IF NEW.snapshot_source_identity IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM dataset_source_retention_members
            WHERE (tenant_id,catalog_name,schema_name,dataset_name,version)=
                  (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
              AND source_identity=NEW.snapshot_source_identity) THEN
            RAISE EXCEPTION 'Dataset snapshot publication differs from enrolled source identity';
        END IF;
        IF NEW.pin_state IS DISTINCT FROM OLD.pin_state THEN
            UPDATE dataset_source_retention_members SET pin_state=NEW.pin_state
            WHERE (tenant_id,catalog_name,schema_name,dataset_name,version)=
                  (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
        END IF;
    ELSIF member_count>1 THEN
        IF OLD.pin_state='ABSENT' AND NEW.state='RETIRED' THEN
            UPDATE dataset_source_retention_members SET pin_state='RELEASED'
                WHERE (tenant_id,catalog_name,schema_name,dataset_name,version)=
                      (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
                  AND pin_state='ABSENT';
            GET DIAGNOSTICS released_count = ROW_COUNT;
        END IF;
        IF NEW.state='PUBLISHED' OR NEW.job_id IS NOT NULL OR NEW.pin_state='RELEASING'
           OR (NEW.pin_state='INTENDED' AND OLD.pin_state='ABSENT' AND intended_count<>member_count)
           OR (NEW.pin_state='PINNED' AND OLD.pin_state<>'PINNED' AND confirmed_count<>member_count)
           OR ((NEW.pin_state='RELEASED' OR NEW.state='RETIRED') AND released_count<>member_count) THEN
            RAISE EXCEPTION 'Dataset lifecycle requires complete member proof; multi-source reads not qualified';
        END IF;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER dataset_source_retention_guard BEFORE UPDATE OF state,pin_state,job_id,snapshot_source_identity
    ON training_dataset_lifecycle FOR EACH ROW EXECUTE FUNCTION dataset_guard_retention_members();
