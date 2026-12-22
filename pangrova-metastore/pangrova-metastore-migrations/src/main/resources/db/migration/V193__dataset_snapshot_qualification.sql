-- Metadata qualification is immutable evidence for a complete independently retained source vector.
-- It is not a public snapshot publication or proof of any Native/Flight data read. V177's public gate stays closed.
CREATE TABLE dataset_snapshot_qualifications (
    tenant_id VARCHAR(255) NOT NULL, catalog_name VARCHAR(255) NOT NULL,
    schema_name VARCHAR(255) NOT NULL, dataset_name VARCHAR(255) NOT NULL, version BIGINT NOT NULL,
    manifest_sha256 VARCHAR(64) NOT NULL CHECK (manifest_sha256 ~ '^[0-9a-f]{64}$'),
    coverage_sha256 VARCHAR(64) NOT NULL CHECK (coverage_sha256 ~ '^[0-9a-f]{64}$'),
    member_count SMALLINT NOT NULL CHECK (member_count BETWEEN 2 AND 16),
    planned_at TIMESTAMPTZ(6) NOT NULL,
    PRIMARY KEY (tenant_id,catalog_name,schema_name,dataset_name,version),
    UNIQUE (tenant_id,catalog_name,schema_name,dataset_name,version,manifest_sha256),
    FOREIGN KEY (tenant_id,catalog_name,schema_name,dataset_name,version)
        REFERENCES training_dataset_lifecycle(tenant_id,catalog_name,schema_name,dataset_name,version)
);

CREATE FUNCTION dataset_guard_snapshot_qualification() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE parent training_dataset_lifecycle%ROWTYPE; member_count INTEGER; pinned_count INTEGER;
BEGIN
    IF TG_OP <> 'INSERT' THEN
        RAISE EXCEPTION 'Dataset snapshot qualification is immutable';
    END IF;
    SELECT * INTO parent FROM training_dataset_lifecycle WHERE
        (tenant_id,catalog_name,schema_name,dataset_name,version)=
        (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version) FOR UPDATE;
    SELECT count(*),count(*) FILTER (WHERE pin_state='PINNED') INTO member_count,pinned_count
        FROM dataset_source_retention_members WHERE (tenant_id,catalog_name,schema_name,dataset_name,version)=
        (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    IF parent.state IS DISTINCT FROM 'PUBLISHING' OR parent.pin_state IS DISTINCT FROM 'PINNED'
        OR parent.read_strategy IS DISTINCT FROM 'SNAPSHOT' OR parent.snapshot_manifest_sha256 IS NOT NULL
        OR parent.retention_until<=NEW.planned_at OR member_count<>NEW.member_count OR pinned_count<>member_count THEN
        RAISE EXCEPTION 'Dataset qualification requires a live complete retained candidate';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER dataset_snapshot_qualification_guard BEFORE INSERT OR UPDATE OR DELETE
    ON dataset_snapshot_qualifications FOR EACH ROW EXECUTE FUNCTION dataset_guard_snapshot_qualification();
CREATE TRIGGER dataset_snapshot_qualification_no_truncate BEFORE TRUNCATE
    ON dataset_snapshot_qualifications FOR EACH STATEMENT EXECUTE FUNCTION dataset_guard_snapshot_qualification();

-- Existing leases remain PUBLIC. A private qualification lease cannot enter ACTIVE; no route can dispatch it.
ALTER TABLE training_dataset_read_leases
    ADD COLUMN read_purpose VARCHAR(16) NOT NULL DEFAULT 'PUBLIC',
    ADD COLUMN qualification_manifest_sha256 VARCHAR(64),
    ADD CONSTRAINT chk_dataset_qualification_read_purpose CHECK (
        (read_purpose='PUBLIC' AND qualification_manifest_sha256 IS NULL)
        OR (read_purpose='QUALIFICATION' AND read_strategy='SNAPSHOT' AND state<>'ACTIVE'
            AND qualification_manifest_sha256 IS NOT NULL AND qualification_manifest_sha256=manifest_sha256)),
    ADD CONSTRAINT fk_dataset_qualification_read_manifest FOREIGN KEY
        (tenant_id,catalog_name,schema_name,dataset_name,version,qualification_manifest_sha256)
        REFERENCES dataset_snapshot_qualifications
        (tenant_id,catalog_name,schema_name,dataset_name,version,manifest_sha256);

CREATE FUNCTION dataset_guard_qualification_read() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE parent training_dataset_lifecycle%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN
        IF OLD.read_purpose='QUALIFICATION' THEN RAISE EXCEPTION 'Qualification read receipt is immutable'; END IF;
        RETURN OLD;
    END IF;
    IF TG_OP='UPDATE' THEN
        IF OLD.read_purpose='PUBLIC' AND NEW.read_purpose='PUBLIC' THEN RETURN NEW; END IF;
        IF OLD.read_purpose IS DISTINCT FROM NEW.read_purpose
            OR ROW(OLD.tenant_id,OLD.read_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version,
                OLD.generation,OLD.read_strategy,OLD.manifest_sha256,OLD.qualification_manifest_sha256,
                OLD.principal,OLD.range_start,OLD.range_stop,OLD.projection_json,OLD.worker_id,OLD.worker_incarnation,
                OLD.owner_id,OLD.owner_incarnation,OLD.owner_fence,OLD.expires_at,OLD.created_at)
                IS DISTINCT FROM ROW(NEW.tenant_id,NEW.read_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,
                NEW.generation,NEW.read_strategy,NEW.manifest_sha256,NEW.qualification_manifest_sha256,
                NEW.principal,NEW.range_start,NEW.range_stop,NEW.projection_json,NEW.worker_id,NEW.worker_incarnation,
                NEW.owner_id,NEW.owner_incarnation,NEW.owner_fence,NEW.expires_at,NEW.created_at) THEN
            RAISE EXCEPTION 'Qualification read identity is immutable';
        END IF;
        IF (OLD.state='DRAINED' AND NEW IS DISTINCT FROM OLD)
            OR (OLD.state='CLOSING' AND NEW.state='PREPARING') OR NEW.state='ACTIVE' THEN
            RAISE EXCEPTION 'Qualification read has no active data route or terminal reversal';
        END IF;
        IF NEW.state='DRAINED' AND OLD.state<>'DRAINED'
            AND (EXISTS (SELECT 1 FROM execution_anchor a WHERE a.execution_id=NEW.read_id)
                OR EXISTS (SELECT 1 FROM tenant_concurrency_queries q
                    WHERE q.query_id=NEW.read_id AND q.execution_bound)) THEN
            RAISE EXCEPTION 'Qualification read requires actual whole-query retirement';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.read_purpose='PUBLIC' THEN
        IF (SELECT count(*) FROM dataset_source_retention_members WHERE
            (tenant_id,catalog_name,schema_name,dataset_name,version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version))>1 THEN
            RAISE EXCEPTION 'Dataset multi-source public reads not qualified';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO parent FROM training_dataset_lifecycle WHERE
        (tenant_id,catalog_name,schema_name,dataset_name,version)=
        (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version) FOR UPDATE;
    IF parent.state IS DISTINCT FROM 'PUBLISHING' OR parent.pin_state IS DISTINCT FROM 'PINNED'
        OR parent.read_strategy IS DISTINCT FROM 'SNAPSHOT' OR parent.snapshot_manifest_sha256 IS NOT NULL
        OR parent.publication_principal IS DISTINCT FROM NEW.principal OR parent.columns_json IS DISTINCT FROM NEW.projection_json
        OR NEW.expires_at>parent.retention_until OR NEW.state<>'PREPARING'
        OR EXISTS (SELECT 1 FROM dataset_source_retention_members WHERE
            (tenant_id,catalog_name,schema_name,dataset_name,version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version) AND pin_state<>'PINNED')
        OR NOT EXISTS (SELECT 1 FROM execution_anchor a JOIN tenant_concurrency_queries q ON q.query_id=a.execution_id
            WHERE a.execution_id=NEW.read_id AND a.owner_id=NEW.owner_id AND a.owner_incarnation=NEW.owner_incarnation
                AND a.fencing_token=NEW.owner_fence AND a.expires_at>clock_timestamp()
                AND q.tenant_id=NEW.tenant_id AND q.execution_bound) THEN
        RAISE EXCEPTION 'Qualification read lacks its exact retained candidate and ordinary query owner';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER dataset_qualification_read_guard BEFORE INSERT OR UPDATE OR DELETE
    ON training_dataset_read_leases FOR EACH ROW EXECUTE FUNCTION dataset_guard_qualification_read();

CREATE FUNCTION dataset_guard_qualification_read_truncate() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM training_dataset_read_leases WHERE read_purpose='QUALIFICATION') THEN
        RAISE EXCEPTION 'Qualification read receipts are immutable';
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER dataset_qualification_read_no_truncate BEFORE TRUNCATE
    ON training_dataset_read_leases FOR EACH STATEMENT EXECUTE FUNCTION dataset_guard_qualification_read_truncate();

-- No source owner can be acknowledged as released while a private candidate has an undrained query.
CREATE FUNCTION dataset_guard_qualification_member_release() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.pin_state IN ('RELEASING','RELEASED') AND NEW.pin_state IS DISTINCT FROM OLD.pin_state
        AND EXISTS (SELECT 1 FROM training_dataset_read_leases WHERE
            (tenant_id,catalog_name,schema_name,dataset_name,version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
            AND read_purpose='QUALIFICATION' AND state<>'DRAINED') THEN
        RAISE EXCEPTION 'Dataset retains every member until qualification query retirement';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER dataset_qualification_member_release_guard BEFORE UPDATE OF pin_state
    ON dataset_source_retention_members FOR EACH ROW EXECUTE FUNCTION dataset_guard_qualification_member_release();
