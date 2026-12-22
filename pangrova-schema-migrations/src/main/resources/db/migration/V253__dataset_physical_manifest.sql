-- Private immutable physical locator metadata; not a read-publication or execution grant.
-- A header and its complete descriptor pages commit in one lifecycle transaction.
CREATE TABLE dataset_physical_split_manifests (
    tenant_id VARCHAR(255) NOT NULL, catalog_name VARCHAR(255) NOT NULL,
    schema_name VARCHAR(255) NOT NULL, dataset_name VARCHAR(255) NOT NULL, version BIGINT NOT NULL,
    plan_sha256 VARCHAR(64) NOT NULL CHECK (plan_sha256 ~ '^[0-9a-f]{64}$'),
    logical_manifest_sha256 VARCHAR(64) NOT NULL CHECK (logical_manifest_sha256 ~ '^[0-9a-f]{64}$'),
    storage_scope_sha256 VARCHAR(64) NOT NULL CHECK (storage_scope_sha256 ~ '^[0-9a-f]{64}$'),
    member_count INTEGER NOT NULL CHECK (member_count BETWEEN 0 AND 100000),
    page_count INTEGER NOT NULL CHECK (page_count BETWEEN 0 AND member_count),
    sealed_at TIMESTAMPTZ(6) NOT NULL,
    PRIMARY KEY (tenant_id,catalog_name,schema_name,dataset_name,version),
    UNIQUE (tenant_id,catalog_name,schema_name,dataset_name,version,plan_sha256),
    FOREIGN KEY (tenant_id,catalog_name,schema_name,dataset_name,version)
        REFERENCES training_dataset_lifecycle(tenant_id,catalog_name,schema_name,dataset_name,version)
);

CREATE TABLE dataset_physical_split_pages (
    tenant_id VARCHAR(255) NOT NULL, catalog_name VARCHAR(255) NOT NULL,
    schema_name VARCHAR(255) NOT NULL, dataset_name VARCHAR(255) NOT NULL, version BIGINT NOT NULL,
    plan_sha256 VARCHAR(64) NOT NULL CHECK (plan_sha256 ~ '^[0-9a-f]{64}$'),
    ordinal INTEGER NOT NULL CHECK (ordinal>=0),
    previous_member_id VARCHAR(64) NOT NULL CHECK ((ordinal=0 AND previous_member_id='')
        OR (ordinal>0 AND previous_member_id ~ '^[0-9a-f]{64}$')),
    last_member_id VARCHAR(64) NOT NULL CHECK (last_member_id ~ '^[0-9a-f]{64}$'
        AND last_member_id>previous_member_id),
    member_count INTEGER NOT NULL CHECK (member_count BETWEEN 1 AND 256),
    page_sha256 VARCHAR(64) NOT NULL CHECK (page_sha256 ~ '^[0-9a-f]{64}$'),
    -- JSON overhead is separately bounded; exact canonical descriptor bytes are validated before the seal.
    members_json TEXT NOT NULL CHECK (octet_length(members_json) BETWEEN 1 AND 2097152),
    PRIMARY KEY (tenant_id,catalog_name,schema_name,dataset_name,version,ordinal),
    UNIQUE (tenant_id,catalog_name,schema_name,dataset_name,version,previous_member_id),
    FOREIGN KEY (tenant_id,catalog_name,schema_name,dataset_name,version,plan_sha256)
        REFERENCES dataset_physical_split_manifests
        (tenant_id,catalog_name,schema_name,dataset_name,version,plan_sha256)
        DEFERRABLE INITIALLY DEFERRED
);

CREATE FUNCTION dataset_guard_physical_manifest() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE parent training_dataset_lifecycle%ROWTYPE;
BEGIN
    IF TG_OP='UPDATE' THEN
        RAISE EXCEPTION 'Physical Dataset manifest receipts are immutable';
    END IF;
    IF TG_OP='DELETE' THEN
        SELECT * INTO parent FROM training_dataset_lifecycle WHERE
            (tenant_id,catalog_name,schema_name,dataset_name,version)=
            (OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version);
        IF parent.pin_state IS DISTINCT FROM 'RELEASED' THEN
            RAISE EXCEPTION 'Physical Dataset metadata retains its exact source owner';
        END IF;
        RETURN OLD;
    END IF;
    SELECT * INTO parent FROM training_dataset_lifecycle WHERE
        (tenant_id,catalog_name,schema_name,dataset_name,version)=
        (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version) FOR UPDATE;
    IF parent.state IS DISTINCT FROM 'PUBLISHED' OR parent.pin_state IS DISTINCT FROM 'PINNED'
        OR parent.read_strategy IS DISTINCT FROM 'SNAPSHOT'
        OR (SELECT count(*) FROM dataset_source_retention_members WHERE
            (tenant_id,catalog_name,schema_name,dataset_name,version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version))<>1
        OR NOT EXISTS (SELECT 1 FROM dataset_source_retention_members m WHERE
            (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
            AND m.ordinal=0 AND m.pin_state='PINNED' AND m.pin_owner=parent.pin_owner
            AND m.source_identity=parent.snapshot_source_identity AND m.source_id=parent.source_id
            AND m.source_snapshot=parent.source_snapshot AND m.source_location=parent.source_location
            AND m.source_catalog_sha256=parent.source_catalog_sha256) THEN
        RAISE EXCEPTION 'Physical manifest requires the live published scalar Dataset owner';
    END IF;
    IF TG_TABLE_NAME='dataset_physical_split_manifests' THEN
        IF NEW.logical_manifest_sha256 IS DISTINCT FROM parent.snapshot_manifest_sha256
            OR NEW.sealed_at>=parent.retention_until THEN
            RAISE EXCEPTION 'Physical manifest differs from the immutable logical publication';
        END IF;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER dataset_physical_manifest_guard BEFORE INSERT OR UPDATE OR DELETE
    ON dataset_physical_split_manifests FOR EACH ROW EXECUTE FUNCTION dataset_guard_physical_manifest();
CREATE TRIGGER dataset_physical_page_guard BEFORE INSERT OR UPDATE OR DELETE
    ON dataset_physical_split_pages FOR EACH ROW EXECUTE FUNCTION dataset_guard_physical_manifest();

-- Header insertion is the seal: page insertion after the header is prohibited.
CREATE FUNCTION dataset_guard_physical_page_insert() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM dataset_physical_split_manifests WHERE
        (tenant_id,catalog_name,schema_name,dataset_name,version)=
        (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)) THEN
        RAISE EXCEPTION 'Physical Dataset manifest is already sealed';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER dataset_physical_page_insert_guard BEFORE INSERT
    ON dataset_physical_split_pages FOR EACH ROW EXECUTE FUNCTION dataset_guard_physical_page_insert();

CREATE FUNCTION dataset_assert_physical_manifest_complete() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE pages INTEGER; members BIGINT; last_ordinal INTEGER;
BEGIN
    SELECT count(*),coalesce(sum(member_count),0),coalesce(max(ordinal),-1)
      INTO pages,members,last_ordinal FROM dataset_physical_split_pages WHERE
        (tenant_id,catalog_name,schema_name,dataset_name,version,plan_sha256)=
        (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,NEW.plan_sha256);
    IF pages<>NEW.page_count OR members<>NEW.member_count OR last_ordinal<>pages-1 THEN
        RAISE EXCEPTION 'Physical Dataset manifest is incomplete';
    END IF;
    IF EXISTS (SELECT 1 FROM dataset_physical_split_pages p
        LEFT JOIN dataset_physical_split_pages prev ON
            (prev.tenant_id,prev.catalog_name,prev.schema_name,prev.dataset_name,prev.version)=
            (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version) AND prev.ordinal=p.ordinal-1
        WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
        AND p.ordinal>0 AND p.previous_member_id IS DISTINCT FROM prev.last_member_id) THEN
        RAISE EXCEPTION 'Physical Dataset manifest page chain is incomplete';
    END IF;
    RETURN NEW;
END $$;
CREATE CONSTRAINT TRIGGER dataset_physical_manifest_complete AFTER INSERT
    ON dataset_physical_split_manifests DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
    EXECUTE FUNCTION dataset_assert_physical_manifest_complete();

-- Exact source retirement already proves all reads and external ownership have drained.
CREATE FUNCTION dataset_reclaim_physical_manifest() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.pin_state='RELEASED' AND OLD.pin_state IS DISTINCT FROM NEW.pin_state THEN
        DELETE FROM dataset_physical_split_pages WHERE
            (tenant_id,catalog_name,schema_name,dataset_name,version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
        DELETE FROM dataset_physical_split_manifests WHERE
            (tenant_id,catalog_name,schema_name,dataset_name,version)=
            (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER dataset_physical_manifest_reclaim AFTER UPDATE OF pin_state
    ON training_dataset_lifecycle FOR EACH ROW EXECUTE FUNCTION dataset_reclaim_physical_manifest();

CREATE FUNCTION dataset_physical_manifest_no_truncate() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Physical Dataset metadata is reclaimed only after retained owner release';
END $$;
CREATE TRIGGER dataset_physical_manifest_truncate_guard BEFORE TRUNCATE
    ON dataset_physical_split_manifests FOR EACH STATEMENT EXECUTE FUNCTION dataset_physical_manifest_no_truncate();
CREATE TRIGGER dataset_physical_page_truncate_guard BEFORE TRUNCATE
    ON dataset_physical_split_pages FOR EACH STATEMENT EXECUTE FUNCTION dataset_physical_manifest_no_truncate();
