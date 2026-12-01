-- Physical companion of the existing compact write receipt; never a second logical commit journal.
-- Initially the private managed Iceberg v2 cohort is admitted. Paimon V183 remains immutable.
CREATE TABLE write_commit_reserved_objects (
    reservation UUID PRIMARY KEY,
    fingerprint VARCHAR(64) NOT NULL REFERENCES write_commit_receipts(commit_fingerprint),
    execution_id VARCHAR(255) NOT NULL,
    tenant_id VARCHAR(255) NOT NULL,
    catalog_name VARCHAR(255) NOT NULL,
    catalog_incarnation VARCHAR(64) NOT NULL,
    catalog_revision BIGINT NOT NULL CHECK(catalog_revision>0),
    schema_name VARCHAR(255) NOT NULL,
    table_name VARCHAR(255) NOT NULL,
    control_table_id UUID NOT NULL REFERENCES table_control_registry(table_id),
    format_table_uuid UUID NOT NULL,
    base_snapshot BIGINT NOT NULL CHECK(base_snapshot>=-1),
    provider TEXT NOT NULL CHECK(provider IN ('S3','OSS')),
    storage_scope VARCHAR(64) NOT NULL CHECK(storage_scope ~ '^[0-9a-f]{64}$'),
    table_root TEXT NOT NULL CHECK(octet_length(table_root) BETWEEN 1 AND 8192),
    uri TEXT NOT NULL CHECK(octet_length(uri) BETWEEN 1 AND 8192),
    object_key TEXT NOT NULL CHECK(octet_length(object_key) BETWEEN 1 AND 1024),
    bytes BIGINT NOT NULL CHECK(bytes>=0),
    sha256 BYTEA NOT NULL CHECK(octet_length(sha256)=32),
    state TEXT NOT NULL DEFAULT 'RESERVED' CHECK(state IN ('RESERVED','STARTED','ACKNOWLEDGED','VERIFIED')),
    object_version TEXT CHECK(octet_length(object_version) BETWEEN 1 AND 1024 AND object_version<>'null'),
    CHECK ((state IN ('ACKNOWLEDGED','VERIFIED')) = (object_version IS NOT NULL))
);
-- Conservative collision denial bounds index keys; exact fields are always checked on access.
CREATE UNIQUE INDEX write_reserved_object_scope_key ON write_commit_reserved_objects(storage_scope,md5(object_key));
CREATE UNIQUE INDEX write_reserved_object_canonical_uri ON write_commit_reserved_objects(provider,md5(uri));
CREATE INDEX write_reserved_object_intent ON write_commit_reserved_objects(fingerprint);
CREATE INDEX write_reserved_object_unresolved ON write_commit_reserved_objects(fingerprint)
    WHERE state IN ('STARTED','ACKNOWLEDGED');

CREATE FUNCTION guard_write_reserved_object() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'Physical write reservation evidence has no deletion authority';
    END IF;
    IF TG_OP='INSERT' THEN
        IF NEW.state<>'RESERVED' OR NEW.object_version IS NOT NULL OR NOT EXISTS (
            SELECT 1 FROM write_commit_journal w
            WHERE w.query_id=NEW.execution_id AND w.commit_fingerprint=NEW.fingerprint
              AND w.tenant_id=NEW.tenant_id AND w.catalog_name=NEW.catalog_name
              AND w.table_name=NEW.schema_name||'.'||NEW.table_name
              AND w.base_snapshot_id=NEW.base_snapshot AND w.state='PENDING' AND NOT w.publication_started
        ) THEN
            RAISE EXCEPTION 'Physical reservation requires its pending original write';
        END IF;
        RETURN NEW;
    END IF;
    IF ROW(NEW.reservation,NEW.fingerprint,NEW.execution_id,NEW.tenant_id,NEW.catalog_name,
           NEW.catalog_incarnation,NEW.catalog_revision,NEW.schema_name,NEW.table_name,NEW.control_table_id,
           NEW.format_table_uuid,NEW.base_snapshot,NEW.provider,NEW.storage_scope,NEW.table_root,
           NEW.uri,NEW.object_key,NEW.bytes,NEW.sha256)
        IS DISTINCT FROM ROW(OLD.reservation,OLD.fingerprint,OLD.execution_id,OLD.tenant_id,OLD.catalog_name,
           OLD.catalog_incarnation,OLD.catalog_revision,OLD.schema_name,OLD.table_name,OLD.control_table_id,
           OLD.format_table_uuid,OLD.base_snapshot,OLD.provider,OLD.storage_scope,OLD.table_root,
           OLD.uri,OLD.object_key,OLD.bytes,OLD.sha256)
        OR NOT ((OLD.state='RESERVED' AND NEW.state='STARTED' AND EXISTS (
                    SELECT 1 FROM write_commit_journal w
                    WHERE w.query_id=OLD.execution_id AND w.commit_fingerprint=OLD.fingerprint
                        AND w.state='PENDING' AND NOT w.publication_started))
            OR (OLD.state='STARTED' AND NEW.state='ACKNOWLEDGED')
            OR (OLD.state='ACKNOWLEDGED' AND NEW.state='VERIFIED' AND NEW.object_version=OLD.object_version))
    THEN
        RAISE EXCEPTION 'Illegal physical write reservation transition';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER write_reserved_object_transition
BEFORE INSERT OR UPDATE OR DELETE ON write_commit_reserved_objects
FOR EACH ROW EXECUTE FUNCTION guard_write_reserved_object();
CREATE TRIGGER write_reserved_object_no_truncate
BEFORE TRUNCATE ON write_commit_reserved_objects
FOR EACH STATEMENT EXECUTE FUNCTION reject_write_commit_journal_truncate();

-- An unresolved original PUT or unverified ACK requires its original redo for recovery.
CREATE FUNCTION retain_unresolved_write_object_redo() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM write_commit_reserved_objects s WHERE s.fingerprint=OLD.commit_fingerprint
               AND s.state IN ('STARTED','ACKNOWLEDGED')) THEN
        RAISE EXCEPTION 'Physical write receipt uncertainty retains original redo';
    END IF;
    RETURN OLD;
END;
$$;
CREATE TRIGGER retain_unresolved_write_object_redo
BEFORE DELETE ON write_commit_journal
FOR EACH ROW EXECUTE FUNCTION retain_unresolved_write_object_redo();
