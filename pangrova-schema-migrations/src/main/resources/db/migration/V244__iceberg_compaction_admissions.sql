-- One original physical preparation identity for a real table-maintenance run.
-- This immutable input is not a write receipt, object slot, publication, or cleanup authority.
-- Existing V192 objects, V194 publications and normal write receipts remain unchanged.
CREATE TABLE iceberg_compaction_admissions (
    fingerprint VARCHAR(64) PRIMARY KEY CHECK(fingerprint ~ '^[0-9a-f]{64}$'),
    run_id UUID NOT NULL UNIQUE REFERENCES table_control_maintenance_run(run_id),
    parent_fingerprint VARCHAR(64) NOT NULL REFERENCES iceberg_catalog_publications(fingerprint),
    actor VARCHAR(255) NOT NULL CHECK(btrim(actor)<>''),
    lease_holder VARCHAR(255) NOT NULL CHECK(btrim(lease_holder)<>''),
    lease_epoch BIGINT NOT NULL CHECK(lease_epoch>0),
    version_before VARCHAR(1024) NOT NULL CHECK(btrim(version_before)<>''),
    admitted_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX iceberg_compaction_admission_parent ON iceberg_compaction_admissions(parent_fingerprint);

CREATE FUNCTION guard_iceberg_compaction_admission() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    original RECORD;
    pointer TEXT;
BEGIN
    IF TG_OP<>'INSERT' THEN
        RAISE EXCEPTION 'Iceberg compaction admission is immutable';
    END IF;
    -- Reference the existing immutable accepted parent and the original active run.
    -- The parent may later come from another qualified owner kind; no DML journal is fabricated here.
    SELECT p.catalog_schema,s.catalog_name,s.schema_name,s.table_name,s.uri,l.expires_at
      INTO original
      FROM iceberg_catalog_publications p
      JOIN write_commit_reserved_objects s ON s.reservation=p.metadata_slot AND s.fingerprint=p.fingerprint
      JOIN table_control_maintenance_run r ON r.run_id=NEW.run_id AND r.table_id=s.control_table_id
      JOIN table_control_registry t ON t.table_id=r.table_id
      JOIN table_control_name_reservation n ON n.table_id=t.table_id
      JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
      WHERE p.fingerprint=NEW.parent_fingerprint AND s.state='VERIFIED'
        AND t.catalog_name=s.catalog_name AND t.schema_name=s.schema_name AND t.table_name=s.table_name
        AND t.catalog_incarnation_id=s.catalog_incarnation AND t.catalog_revision=s.catalog_revision
        AND t.state='ACTIVE' AND t.ownership_mode='MANAGED' AND t.format='ICEBERG'
        AND t.format_table_uuid=s.format_table_uuid::text AND t.format_location=s.table_root
        AND n.catalog_name=s.catalog_name AND n.schema_name=s.schema_name AND n.table_name=s.table_name
        AND r.state='RUNNING' AND r.operation IN ('COMPACT','OPTIMIZE')
        AND r.actor=NEW.actor AND r.version_before=NEW.version_before
        AND r.details->>'maintenance_tenant'=s.tenant_id
        AND r.details->>'lease_holder'=NEW.lease_holder AND r.details->>'lease_epoch'=NEW.lease_epoch::text
        AND l.holder_id=NEW.lease_holder AND l.epoch=NEW.lease_epoch
      FOR SHARE OF t,n,r,l;
    -- Recheck wall-clock expiry after row acquisition, not before a blocking lock.
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Iceberg compaction admission requires its current original maintenance run';
    END IF;
    IF original.expires_at<=clock_timestamp() THEN
        RAISE EXCEPTION 'Iceberg compaction admission requires its unexpired original lease';
    END IF;
    -- The SDK pointer must still designate this accepted parent, under the same PG transaction.
    EXECUTE format('SELECT metadata_location FROM %I.iceberg_tables WHERE catalog_name=$1 '
                   'AND table_namespace=$2 AND table_name=$3 '
                   'AND (iceberg_type=''TABLE'' OR iceberg_type IS NULL) FOR SHARE', original.catalog_schema)
      INTO STRICT pointer USING original.catalog_name,original.schema_name,original.table_name;
    IF pointer IS DISTINCT FROM original.uri THEN
        RAISE EXCEPTION 'Iceberg compaction admission requires its current accepted parent';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER iceberg_compaction_admission_immutable
BEFORE INSERT OR UPDATE OR DELETE ON iceberg_compaction_admissions
FOR EACH ROW EXECUTE FUNCTION guard_iceberg_compaction_admission();
CREATE TRIGGER iceberg_compaction_admission_no_truncate
BEFORE TRUNCATE ON iceberg_compaction_admissions
FOR EACH STATEMENT EXECUTE FUNCTION reject_write_commit_journal_truncate();
