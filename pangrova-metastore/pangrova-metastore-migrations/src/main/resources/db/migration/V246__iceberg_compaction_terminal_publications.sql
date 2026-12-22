-- Extend the one immutable accepted-publication contract to the common owner registry.
-- The original maintenance run is its logical terminal authority; do not create a second journal.
-- V192/V245 still admit only ordinary write slots. This is a publication/terminal representation,
-- not physical maintenance admission and not a public COMPACT route.
LOCK TABLE table_control_maintenance_run IN SHARE ROW EXCLUSIVE MODE;
LOCK TABLE iceberg_catalog_publications IN ACCESS EXCLUSIVE MODE;

ALTER TABLE iceberg_catalog_publications
    DROP CONSTRAINT iceberg_catalog_publications_fingerprint_fkey,
    ADD CONSTRAINT iceberg_catalog_publication_owner_fkey
        FOREIGN KEY (fingerprint) REFERENCES iceberg_object_owners(fingerprint);

-- Validate the original current maintenance run, exact parent, and original SDK slots
-- in the publication transaction. The current physical-slot policy remains independent.
CREATE FUNCTION require_iceberg_compaction_publication(accepted_row iceberg_catalog_publications)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    original RECORD;
    pointer TEXT;
BEGIN
    SELECT p.catalog_schema,b.uri AS base_uri,n.catalog_name,n.schema_name,n.table_name,l.expires_at
      INTO original
      FROM iceberg_compaction_admissions a
      JOIN iceberg_object_owners o ON o.compaction_fingerprint=a.fingerprint AND o.fingerprint=a.fingerprint
      JOIN iceberg_catalog_publications p ON p.fingerprint=a.parent_fingerprint
      JOIN write_commit_reserved_objects b ON b.reservation=p.metadata_slot
      JOIN write_commit_reserved_objects n ON n.reservation=(accepted_row).metadata_slot
      JOIN table_control_maintenance_run r ON r.run_id=a.run_id AND r.table_id=n.control_table_id
      JOIN table_control_registry t ON t.table_id=r.table_id
      JOIN table_control_name_reservation rn ON rn.table_id=t.table_id
      JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
      WHERE a.fingerprint=(accepted_row).fingerprint
        AND a.parent_fingerprint=(accepted_row).parent_fingerprint
        AND p.catalog_schema=(accepted_row).catalog_schema AND b.reservation=(accepted_row).base_slot
        AND p.sequence_number=(accepted_row).sequence_number-1 AND p.snapshot_id=n.base_snapshot
        AND p.snapshot_id<>(accepted_row).snapshot_id
        AND n.fingerprint=a.fingerprint AND n.execution_id=a.run_id::text
        AND n.state='VERIFIED' AND b.state='VERIFIED'
        AND n.control_table_id=b.control_table_id AND n.format_table_uuid=b.format_table_uuid
        AND n.tenant_id=b.tenant_id AND n.catalog_name=b.catalog_name
        AND n.catalog_incarnation=b.catalog_incarnation AND n.catalog_revision=b.catalog_revision
        AND n.schema_name=b.schema_name AND n.table_name=b.table_name
        AND n.provider=b.provider AND n.storage_scope=b.storage_scope AND n.table_root=b.table_root
        AND t.catalog_name=n.catalog_name AND t.schema_name=n.schema_name AND t.table_name=n.table_name
        AND t.catalog_incarnation_id=n.catalog_incarnation AND t.catalog_revision=n.catalog_revision
        AND t.state='ACTIVE' AND t.ownership_mode='MANAGED' AND t.format='ICEBERG'
        AND t.format_table_uuid=n.format_table_uuid::text AND t.format_location=n.table_root
        AND rn.catalog_name=n.catalog_name AND rn.schema_name=n.schema_name AND rn.table_name=n.table_name
        AND r.state='RUNNING' AND r.operation IN ('COMPACT','OPTIMIZE')
        AND r.actor=a.actor AND r.version_before=a.version_before
        AND r.details->>'maintenance_tenant'=n.tenant_id
        AND r.details->>'lease_holder'=a.lease_holder AND r.details->>'lease_epoch'=a.lease_epoch::text
        AND l.holder_id=a.lease_holder AND l.epoch=a.lease_epoch
      FOR SHARE OF t,rn,r,l;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Iceberg publication requires its original verified SDK slots';
    END IF;
    IF original.expires_at<=clock_timestamp() THEN
        RAISE EXCEPTION 'Iceberg compaction publication requires its unexpired original lease';
    END IF;
    EXECUTE format('SELECT metadata_location FROM %I.iceberg_tables WHERE catalog_name=$1 '
                   'AND table_namespace=$2 AND table_name=$3 '
                   'AND (iceberg_type=''TABLE'' OR iceberg_type IS NULL) FOR UPDATE', original.catalog_schema)
      INTO STRICT pointer USING original.catalog_name,original.schema_name,original.table_name;
    IF pointer IS DISTINCT FROM original.base_uri THEN
        RAISE EXCEPTION 'Iceberg compaction publication requires its current accepted parent';
    END IF;
END;
$$;

-- Historical maintenance reads do not require a live lease. They require the exact
-- immutable accepted row, original admission, and terminal outcome of that original run.
CREATE FUNCTION iceberg_compaction_terminal_matches(
    accepted_row iceberg_catalog_publications, run_row table_control_maintenance_run)
RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS (
        SELECT 1 FROM iceberg_compaction_admissions a
        JOIN iceberg_object_owners o ON o.compaction_fingerprint=a.fingerprint AND o.fingerprint=a.fingerprint
        JOIN write_commit_reserved_objects n ON n.reservation=(accepted_row).metadata_slot
        WHERE a.fingerprint=(accepted_row).fingerprint
          AND a.parent_fingerprint=(accepted_row).parent_fingerprint
          AND n.fingerprint=a.fingerprint AND n.execution_id=a.run_id::text
          AND n.state='VERIFIED' AND (run_row).run_id=a.run_id AND (run_row).table_id=n.control_table_id
          AND (run_row).state='SUCCEEDED' AND (run_row).operation IN ('COMPACT','OPTIMIZE')
          AND (run_row).actor=a.actor AND (run_row).version_before=a.version_before
          AND btrim((run_row).version_after)<>'' AND (run_row).version_after<>a.version_before
          AND (run_row).finished_at IS NOT NULL AND (run_row).finished_at>=(run_row).started_at
          AND (run_row).details->>'maintenance_tenant'=n.tenant_id
          AND (run_row).details->>'lease_holder'=a.lease_holder
          AND (run_row).details->>'lease_epoch'=a.lease_epoch::text
          AND (run_row).details->>'iceberg_compaction_fingerprint'=(accepted_row).fingerprint
          AND (run_row).details->>'iceberg_compaction_parent'=(accepted_row).parent_fingerprint
          AND (run_row).details->>'iceberg_snapshot_id'=(accepted_row).snapshot_id::text
          AND (run_row).details->>'iceberg_sequence_number'=(accepted_row).sequence_number::text
          AND (run_row).details->>'iceberg_membership_sha256'=encode((accepted_row).membership_sha256,'hex')
          AND (run_row).details->>'iceberg_version_after'=(run_row).version_after
    );
$$;

-- Only an accepted compaction run becomes immutable here. Unpublished ordinary
-- maintenance runs retain their existing state transition and failure semantics.
CREATE FUNCTION guard_iceberg_compaction_terminal_run() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    accepted_row iceberg_catalog_publications%ROWTYPE;
    expiry TIMESTAMPTZ;
BEGIN
    SELECT p.* INTO accepted_row
      FROM iceberg_compaction_admissions a JOIN iceberg_catalog_publications p ON p.fingerprint=a.fingerprint
      WHERE a.run_id=OLD.run_id;
    IF NOT FOUND THEN
        IF TG_OP='DELETE' THEN RETURN OLD; END IF;
        RETURN NEW;
    END IF;
    IF TG_OP='DELETE' OR OLD.state<>'RUNNING' THEN
        RAISE EXCEPTION 'Iceberg accepted compaction terminal run is immutable';
    END IF;
    IF ROW(NEW.run_id,NEW.table_id,NEW.operation,NEW.mode,NEW.version_before,NEW.actor,NEW.started_at)
       IS DISTINCT FROM ROW(OLD.run_id,OLD.table_id,OLD.operation,OLD.mode,OLD.version_before,OLD.actor,OLD.started_at)
       OR NOT (OLD.details <@ NEW.details)
       OR NOT iceberg_compaction_terminal_matches(accepted_row,NEW) THEN
        RAISE EXCEPTION 'Iceberg compaction terminal evidence must match its accepted publication';
    END IF;
    SELECT l.expires_at INTO expiry FROM distributed_lease l
      WHERE l.lease_key='table-maintenance:'||NEW.table_id::text
        AND l.holder_id=NEW.details->>'lease_holder' AND l.epoch::text=NEW.details->>'lease_epoch'
      FOR SHARE OF l;
    IF NOT FOUND OR expiry<=clock_timestamp() THEN
        RAISE EXCEPTION 'Iceberg compaction terminal requires its unexpired original lease';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER iceberg_compaction_terminal_immutable
BEFORE UPDATE OR DELETE ON table_control_maintenance_run
FOR EACH ROW EXECUTE FUNCTION guard_iceberg_compaction_terminal_run();

-- Original V213 DML conditions remain exact; only the second owner kind is added.
CREATE OR REPLACE FUNCTION guard_iceberg_catalog_publication() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP<>'INSERT' THEN RAISE EXCEPTION 'Iceberg accepted publication evidence is immutable'; END IF;
    IF EXISTS (
        SELECT 1 FROM write_commit_reserved_objects n
        JOIN write_commit_reserved_objects b ON b.reservation=NEW.base_slot
        JOIN write_commit_journal w ON w.commit_fingerprint=n.fingerprint
        WHERE n.reservation=NEW.metadata_slot AND n.fingerprint=NEW.fingerprint
          AND n.state='VERIFIED' AND b.state='VERIFIED'
          AND n.control_table_id=b.control_table_id AND n.format_table_uuid=b.format_table_uuid
          AND n.catalog_name=b.catalog_name AND n.catalog_incarnation=b.catalog_incarnation
          AND n.catalog_revision=b.catalog_revision AND n.schema_name=b.schema_name AND n.table_name=b.table_name
          AND n.provider=b.provider AND n.storage_scope=b.storage_scope AND n.table_root=b.table_root
          AND w.state='PENDING' AND w.publication_started
          AND (w.write_mode='INSERT' OR (w.write_mode='OVERWRITE'
                                        AND NEW.parent_fingerprint IS NOT NULL AND n.base_snapshot>0))
          AND ((NEW.parent_fingerprint IS NULL AND n.base_snapshot=-1 AND b.fingerprint=n.fingerprint)
            OR EXISTS (SELECT 1 FROM iceberg_catalog_publications p
                       WHERE p.fingerprint=NEW.parent_fingerprint AND p.metadata_slot=NEW.base_slot
                         AND p.snapshot_id=n.base_snapshot AND p.sequence_number=NEW.sequence_number-1))
    ) THEN RETURN NEW; END IF;
    PERFORM require_iceberg_compaction_publication(NEW);
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION guard_iceberg_catalog_publication_member() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP<>'INSERT' THEN RAISE EXCEPTION 'Iceberg exact member evidence is immutable'; END IF;
    IF EXISTS (
        SELECT 1 FROM iceberg_catalog_publications a
        JOIN write_commit_journal w ON w.commit_fingerprint=a.fingerprint
        JOIN write_commit_reserved_objects s ON s.reservation=NEW.reservation
        WHERE a.fingerprint=NEW.fingerprint AND w.state='PENDING' AND w.publication_started
          AND s.state='VERIFIED'
          AND (s.fingerprint=a.fingerprint OR EXISTS (
              SELECT 1 FROM iceberg_catalog_publication_members p
              WHERE p.fingerprint=a.parent_fingerprint AND p.reservation=s.reservation))
    ) THEN RETURN NEW; END IF;
    IF NOT EXISTS (
        SELECT 1 FROM iceberg_catalog_publications a
        JOIN iceberg_compaction_admissions m ON m.fingerprint=a.fingerprint
        JOIN table_control_maintenance_run r ON r.run_id=m.run_id
        JOIN write_commit_reserved_objects s ON s.reservation=NEW.reservation
        WHERE a.fingerprint=NEW.fingerprint AND r.state='RUNNING'
          AND s.state='VERIFIED'
          AND (s.fingerprint=a.fingerprint OR EXISTS (
              SELECT 1 FROM iceberg_catalog_publication_members p
              WHERE p.fingerprint=a.parent_fingerprint AND p.reservation=s.reservation))
    ) THEN RAISE EXCEPTION 'Iceberg member must inherit or originate in the same verified publication'; END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION verify_iceberg_catalog_publication_atomic() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    n write_commit_reserved_objects%ROWTYPE;
    b write_commit_reserved_objects%ROWTYPE;
    pointer_matches INTEGER;
BEGIN
    SELECT * INTO STRICT n FROM write_commit_reserved_objects WHERE reservation=NEW.metadata_slot;
    SELECT * INTO STRICT b FROM write_commit_reserved_objects WHERE reservation=NEW.base_slot;
    IF NOT EXISTS (
        SELECT 1 FROM write_commit_receipts r WHERE r.commit_fingerprint=NEW.fingerprint
          AND r.state='COMMITTED' AND r.published_version=NEW.snapshot_id
          AND r.manifest_sha256=NEW.membership_sha256
    ) AND NOT EXISTS (
        SELECT 1 FROM iceberg_compaction_admissions a
        JOIN table_control_maintenance_run r ON r.run_id=a.run_id
        WHERE a.fingerprint=NEW.fingerprint AND iceberg_compaction_terminal_matches(NEW,r)
    ) THEN RAISE EXCEPTION 'Iceberg exact closure and terminal authority must commit together'; END IF;
    IF NEW.member_count<>(SELECT count(*) FROM iceberg_catalog_publication_members m
                              WHERE m.fingerprint=NEW.fingerprint)
      OR NOT EXISTS (SELECT 1 FROM iceberg_catalog_publication_members m
                        WHERE m.fingerprint=NEW.fingerprint AND m.reservation=NEW.metadata_slot)
    THEN RAISE EXCEPTION 'Iceberg exact closure and journal must commit together'; END IF;
    EXECUTE format('SELECT count(*) FROM %I.iceberg_tables WHERE catalog_name=$1 AND table_namespace=$2 '
                   'AND table_name=$3 AND metadata_location=$4 AND previous_metadata_location=$5 '
                   'AND (iceberg_type=''TABLE'' OR iceberg_type IS NULL)', NEW.catalog_schema)
      INTO pointer_matches USING n.catalog_name,n.schema_name,n.table_name,n.uri,b.uri;
    IF pointer_matches<>1 THEN RAISE EXCEPTION 'Iceberg SDK pointer and journal must commit together'; END IF;
    RETURN NEW;
END;
$$;
