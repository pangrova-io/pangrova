-- Original maintenance input and a single typed physical owner namespace.
-- No reserve, preparation, publication, task, or GC permission is introduced here.
CREATE TABLE paimon_compaction_admissions (
    fingerprint VARCHAR(64) PRIMARY KEY CHECK(fingerprint ~ '^[0-9a-f]{64}$'),
    run_id UUID NOT NULL UNIQUE REFERENCES table_control_maintenance_run(run_id),
    parent_fingerprint VARCHAR(64) NOT NULL REFERENCES paimon_catalog_publications(fingerprint),
    actor VARCHAR(255) NOT NULL CHECK(btrim(actor)<>''),
    lease_holder VARCHAR(255) NOT NULL CHECK(btrim(lease_holder)<>''),
    lease_epoch BIGINT NOT NULL CHECK(lease_epoch>0),
    version_before VARCHAR(1024) NOT NULL CHECK(btrim(version_before)<>''),
    admitted_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX paimon_compaction_admission_parent ON paimon_compaction_admissions(parent_fingerprint);

CREATE FUNCTION guard_paimon_compaction_admission() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    expiry TIMESTAMPTZ;
BEGIN
    IF TG_OP<>'INSERT' THEN
        RAISE EXCEPTION 'Paimon original compaction admission is immutable';
    END IF;
    -- Exact serving parent, physical identity, run, logical name and current lease.
    -- The format-owned token is reconstructed from the original accepted publication.
    SELECT l.expires_at INTO expiry
      FROM paimon_accepted_publication_inventory p
      JOIN paimon_catalog_heads h ON h.table_uuid=p.table_uuid AND h.branch=p.branch
      JOIN table_control_maintenance_run r ON r.run_id=NEW.run_id
      JOIN table_control_registry t ON t.table_id=r.table_id
      JOIN table_control_name_reservation n ON n.table_id=t.table_id
      JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
      WHERE p.fingerprint=NEW.parent_fingerprint
        AND h.reference_revision=p.selected_revision AND h.snapshot_id=p.selected_snapshot
        AND t.catalog_name=h.catalog_name AND t.schema_name=h.schema_name AND t.table_name=h.table_name
        AND t.catalog_incarnation_id=h.catalog_incarnation AND t.catalog_revision=h.catalog_revision
        AND t.state='ACTIVE' AND t.ownership_mode='MANAGED' AND t.format='PAIMON'
        AND t.format_table_uuid=h.table_uuid::text AND t.format_location=h.table_root
        AND n.catalog_name=h.catalog_name AND n.schema_name=h.schema_name AND n.table_name=h.table_name
        AND r.state='RUNNING' AND r.operation IN ('COMPACT','OPTIMIZE')
        AND r.actor=NEW.actor AND r.version_before=NEW.version_before
        AND NEW.version_before='paimon-publication-v1:'||p.selected_revision::text||':'||p.fingerprint
            ||':'||encode(p.request_digest,'hex')||':'||encode(p.membership_digest,'hex')||':'||p.member_count::text
        AND r.details->>'maintenance_tenant'=h.tenant_id
        AND r.details->>'lease_holder'=NEW.lease_holder AND r.details->>'lease_epoch'=NEW.lease_epoch::text
        AND l.holder_id=NEW.lease_holder AND l.epoch=NEW.lease_epoch
      FOR SHARE OF h,t,n,r,l;
    IF NOT FOUND OR expiry<=clock_timestamp() THEN
        RAISE EXCEPTION 'Paimon compaction admission requires its current accepted parent and unexpired original run';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER paimon_compaction_admission_immutable
BEFORE INSERT OR UPDATE OR DELETE ON paimon_compaction_admissions
FOR EACH ROW EXECUTE FUNCTION guard_paimon_compaction_admission();
CREATE TRIGGER paimon_compaction_admission_no_truncate
BEFORE TRUNCATE ON paimon_compaction_admissions
FOR EACH STATEMENT EXECUTE FUNCTION reject_write_commit_journal_truncate();

-- Owner references only: the original DML receipt and maintenance run remain the
-- terminal authorities. V178 and V183 ordinary receipt FKs and gates stay intact.
CREATE TABLE paimon_catalog_owners (
    fingerprint VARCHAR(64) PRIMARY KEY CHECK(fingerprint ~ '^[0-9a-f]{64}$'),
    write_fingerprint VARCHAR(64) UNIQUE REFERENCES write_commit_receipts(commit_fingerprint),
    compaction_fingerprint VARCHAR(64) UNIQUE REFERENCES paimon_compaction_admissions(fingerprint),
    CHECK((write_fingerprint IS NOT NULL)<>(compaction_fingerprint IS NOT NULL)),
    CHECK(fingerprint=COALESCE(write_fingerprint,compaction_fingerprint))
);
-- Acquire both original relations before backfill/trigger installation, so no
-- concurrent ordinary input can slip between the inventory and the trigger.
LOCK TABLE paimon_catalog_preparations,paimon_reserved_append_objects IN ACCESS EXCLUSIVE MODE;
INSERT INTO paimon_catalog_owners(fingerprint,write_fingerprint)
SELECT fingerprint,fingerprint FROM (
    SELECT fingerprint FROM paimon_catalog_preparations
    UNION SELECT fingerprint FROM paimon_reserved_append_objects
) original;
CREATE TRIGGER paimon_catalog_owner_immutable
BEFORE UPDATE OR DELETE ON paimon_catalog_owners
FOR EACH ROW EXECUTE FUNCTION reject_paimon_catalog_evidence_mutation();
CREATE TRIGGER paimon_catalog_owner_no_truncate
BEFORE TRUNCATE ON paimon_catalog_owners
FOR EACH STATEMENT EXECUTE FUNCTION reject_write_commit_journal_truncate();

CREATE FUNCTION register_paimon_write_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM paimon_catalog_owners o
        WHERE o.fingerprint=NEW.fingerprint AND o.write_fingerprint=NEW.fingerprint) THEN
        INSERT INTO paimon_catalog_owners(fingerprint,write_fingerprint)
        SELECT r.commit_fingerprint,r.commit_fingerprint FROM write_commit_receipts r
        WHERE r.commit_fingerprint=NEW.fingerprint ON CONFLICT(fingerprint) DO NOTHING;
        IF NOT EXISTS (SELECT 1 FROM paimon_catalog_owners o
            WHERE o.fingerprint=NEW.fingerprint AND o.write_fingerprint=NEW.fingerprint) THEN
            RAISE EXCEPTION 'Paimon ordinary input requires its original write owner';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER paimon_preparation_register_owner
BEFORE INSERT ON paimon_catalog_preparations
FOR EACH ROW EXECUTE FUNCTION register_paimon_write_owner();
CREATE TRIGGER paimon_reserved_object_register_owner
BEFORE INSERT ON paimon_reserved_append_objects
FOR EACH ROW EXECUTE FUNCTION register_paimon_write_owner();

CREATE FUNCTION register_paimon_compaction_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO paimon_catalog_owners(fingerprint,compaction_fingerprint)
    VALUES(NEW.fingerprint,NEW.fingerprint);
    RETURN NEW;
END;
$$;
CREATE TRIGGER paimon_compaction_admission_owner
AFTER INSERT ON paimon_compaction_admissions
FOR EACH ROW EXECUTE FUNCTION register_paimon_compaction_owner();
