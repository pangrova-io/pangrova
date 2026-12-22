-- Coordinator metadata preparation is a distinct original phase, never a synthetic Worker.
CREATE TABLE paimon_compaction_preparation_starts (
    fingerprint VARCHAR(64) PRIMARY KEY REFERENCES paimon_compaction_admissions(fingerprint),
    started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
ALTER TABLE paimon_reserved_append_objects
    ADD COLUMN compaction_preparation BOOLEAN NOT NULL DEFAULT FALSE,
    ADD CHECK(NOT compaction_preparation OR (compaction_issuance_event IS NULL AND issued_event IS NULL));

CREATE FUNCTION require_live_paimon_compaction_preparation(owner_fingerprint VARCHAR) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM paimon_compaction_admissions a
      JOIN paimon_catalog_owners o ON o.fingerprint=a.fingerprint AND o.compaction_fingerprint=a.fingerprint
      JOIN paimon_catalog_publications parent ON parent.fingerprint=a.parent_fingerprint
      JOIN paimon_catalog_heads h ON h.table_uuid=parent.table_uuid AND h.branch=parent.branch
      JOIN table_control_maintenance_run r ON r.run_id=a.run_id
      JOIN table_control_registry t ON t.table_id=r.table_id
      JOIN table_control_name_reservation n ON n.table_id=t.table_id
      JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
      WHERE a.fingerprint=owner_fingerprint
        AND h.reference_revision=parent.reference_revision AND h.snapshot_id=parent.snapshot_id
        AND t.catalog_name=h.catalog_name AND t.schema_name=h.schema_name AND t.table_name=h.table_name
        AND t.catalog_incarnation_id=h.catalog_incarnation AND t.catalog_revision=h.catalog_revision
        AND t.state='ACTIVE' AND t.ownership_mode='MANAGED' AND t.format='PAIMON'
        AND t.format_table_uuid=h.table_uuid::text AND t.format_location=h.table_root
        AND n.catalog_name=h.catalog_name AND n.schema_name=h.schema_name AND n.table_name=h.table_name
        AND r.state='RUNNING' AND r.operation='COMPACT' AND r.version_before=a.version_before
        AND r.actor=a.actor AND r.details->>'maintenance_tenant'=h.tenant_id
        AND r.details->>'lease_holder'=a.lease_holder AND r.details->>'lease_epoch'=a.lease_epoch::text
        AND l.holder_id=a.lease_holder AND l.epoch=a.lease_epoch
      FOR SHARE OF h,r,t,n,l;
    IF NOT FOUND OR NOT EXISTS (
        SELECT 1 FROM paimon_compaction_admissions a JOIN table_control_maintenance_run r ON r.run_id=a.run_id
          JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
        WHERE a.fingerprint=owner_fingerprint AND l.expires_at>clock_timestamp()
    ) THEN
        RAISE EXCEPTION 'Paimon compact preparation requires its live original maintenance owner and head';
    END IF;
END $$;

CREATE FUNCTION paimon_compaction_physical_completion(a paimon_compaction_admissions)
RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT paimon_compaction_worker_completion(a) AND NOT EXISTS (
        SELECT 1 FROM compaction_group_attempts g
        LEFT JOIN paimon_compaction_stage_executions s ON s.issuance_event=g.attempt_id
        WHERE g.run_id=(a).run_id AND (s.sealed_at IS NULL OR s.fingerprint<>(a).fingerprint))
$$;

CREATE FUNCTION guard_paimon_compaction_preparation_start() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP<>'INSERT' THEN
        RAISE EXCEPTION 'Original Paimon compact preparation start is immutable';
    END IF;
    PERFORM require_live_paimon_compaction_preparation(NEW.fingerprint);
    IF NOT EXISTS(SELECT 1 FROM paimon_compaction_admissions a
        WHERE a.fingerprint=NEW.fingerprint AND paimon_compaction_physical_completion(a)) THEN
        RAISE EXCEPTION 'Paimon compact preparation requires all originally sealed physical outputs and independent drains';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER paimon_compaction_prepare_start_immutable BEFORE INSERT OR UPDATE OR DELETE
    ON paimon_compaction_preparation_starts FOR EACH ROW EXECUTE FUNCTION guard_paimon_compaction_preparation_start();
CREATE TRIGGER paimon_compaction_prepare_start_no_truncate BEFORE TRUNCATE
    ON paimon_compaction_preparation_starts FOR EACH STATEMENT EXECUTE FUNCTION reject_write_commit_journal_truncate();

-- Preserve ordinary APPEND and original physical Worker reservation semantics.
DROP TRIGGER paimon_reserved_object_register_owner ON paimon_reserved_append_objects;
CREATE TRIGGER paimon_reserved_object_register_owner BEFORE INSERT OR UPDATE ON paimon_reserved_append_objects
    FOR EACH ROW WHEN (NOT NEW.compaction_preparation) EXECUTE FUNCTION guard_paimon_reserved_stage_owner();
CREATE FUNCTION guard_paimon_preparation_reservation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' AND NEW.compaction_preparation IS DISTINCT FROM OLD.compaction_preparation THEN
        RAISE EXCEPTION 'Paimon reservation physical phase is immutable';
    END IF;
    IF NOT NEW.compaction_preparation THEN RETURN NEW; END IF;
    PERFORM require_live_paimon_compaction_preparation(NEW.fingerprint);
    PERFORM 1 FROM paimon_compaction_preparation_starts s
        JOIN paimon_compaction_admissions a ON a.fingerprint=s.fingerprint
        JOIN paimon_catalog_publications parent ON parent.fingerprint=a.parent_fingerprint
        JOIN paimon_catalog_heads h ON h.table_uuid=parent.table_uuid AND h.branch=parent.branch
        WHERE s.fingerprint=NEW.fingerprint AND (NEW.table_uuid,NEW.branch,NEW.parent_revision,
            NEW.parent_snapshot,NEW.storage_scope)=(parent.table_uuid,parent.branch,parent.reference_revision,
            parent.snapshot_id,h.storage_namespace)
        AND NEW.compaction_issuance_event IS NULL AND NEW.issued_event IS NULL
        AND left(NEW.uri,length(h.table_root)+10)=h.table_root||'/manifest/'
        AND NOT EXISTS(SELECT 1 FROM paimon_catalog_preparations p WHERE p.fingerprint=s.fingerprint)
        FOR SHARE OF s;
    IF NOT FOUND THEN RAISE EXCEPTION 'Paimon compact metadata reservation requires its exact original preparation phase'; END IF;
    IF TG_OP='INSERT' AND EXISTS(SELECT 1 FROM paimon_catalog_members m
        WHERE md5(m.uri)=md5(NEW.uri) AND m.uri=NEW.uri) THEN
        RAISE EXCEPTION 'Paimon compact metadata name was already retained';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER paimon_compaction_metadata_reservation BEFORE INSERT OR UPDATE ON paimon_reserved_append_objects
    FOR EACH ROW EXECUTE FUNCTION guard_paimon_preparation_reservation();

-- Original format-specific typed preparation; the existing immutable membership seal
-- and V254 atomic terminal pointer constraint remain the final publication authority.
DROP TRIGGER paimon_preparation_register_owner ON paimon_catalog_preparations;
CREATE FUNCTION guard_paimon_typed_preparation_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS(SELECT 1 FROM paimon_catalog_owners o
        WHERE o.fingerprint=NEW.fingerprint AND o.compaction_fingerprint=NEW.fingerprint) THEN
        PERFORM require_live_paimon_compaction_preparation(NEW.fingerprint);
        IF NOT EXISTS(SELECT 1 FROM paimon_compaction_preparation_starts s
            JOIN paimon_compaction_admissions a ON a.fingerprint=s.fingerprint
            JOIN paimon_catalog_publications parent ON parent.fingerprint=a.parent_fingerprint
            WHERE s.fingerprint=NEW.fingerprint AND paimon_compaction_physical_completion(a)
              AND (NEW.table_uuid,NEW.branch,NEW.parent_revision,NEW.parent_snapshot)
                  =(parent.table_uuid,parent.branch,parent.reference_revision,parent.snapshot_id)) THEN
            RAISE EXCEPTION 'Paimon compact prepare requires the original complete physical proof and metadata phase';
        END IF;
        RETURN NEW;
    END IF;
    IF NOT EXISTS(SELECT 1 FROM paimon_catalog_owners o
        WHERE o.fingerprint=NEW.fingerprint AND o.write_fingerprint=NEW.fingerprint) THEN
        INSERT INTO paimon_catalog_owners(fingerprint,write_fingerprint)
        SELECT r.commit_fingerprint,r.commit_fingerprint FROM write_commit_receipts r
        WHERE r.commit_fingerprint=NEW.fingerprint ON CONFLICT(fingerprint) DO NOTHING;
        IF NOT EXISTS(SELECT 1 FROM paimon_catalog_owners o
            WHERE o.fingerprint=NEW.fingerprint AND o.write_fingerprint=NEW.fingerprint) THEN
            RAISE EXCEPTION 'Paimon ordinary input requires its original write owner';
        END IF;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER paimon_preparation_register_owner BEFORE INSERT ON paimon_catalog_preparations
    FOR EACH ROW EXECUTE FUNCTION guard_paimon_typed_preparation_owner();

CREATE OR REPLACE VIEW paimon_accepted_publication_inventory AS
SELECT h.*,p.reference_revision AS selected_revision,p.snapshot_id AS selected_snapshot,p.fingerprint,
       a.request_digest,a.membership_digest,s.member_count
FROM paimon_catalog_publications p
JOIN paimon_catalog_heads h ON h.table_uuid=p.table_uuid AND h.branch=p.branch
JOIN paimon_catalog_preparations a ON a.fingerprint=p.fingerprint
JOIN paimon_catalog_membership_seals s ON s.fingerprint=p.fingerprint
JOIN paimon_catalog_owners o ON o.fingerprint=p.fingerprint AND o.write_fingerprint=p.fingerprint
JOIN write_commit_receipts w ON w.commit_fingerprint=o.write_fingerprint
WHERE w.state='COMMITTED' AND w.published_version=p.snapshot_id AND w.manifest_sha256=a.request_digest
  AND w.tenant_id=h.tenant_id AND w.catalog_name=h.catalog_name
  AND w.table_name=h.schema_name || '.' || h.table_name
  AND w.base_snapshot_id=CASE WHEN p.parent_snapshot=0 THEN -1 ELSE p.parent_snapshot END
  AND h.snapshot_id>=p.snapshot_id
UNION ALL
SELECT h.*,p.reference_revision AS selected_revision,p.snapshot_id AS selected_snapshot,p.fingerprint,
       a.request_digest,a.membership_digest,s.member_count
FROM paimon_catalog_publications p
JOIN paimon_catalog_heads h ON h.table_uuid=p.table_uuid AND h.branch=p.branch
JOIN paimon_catalog_preparations a ON a.fingerprint=p.fingerprint
JOIN paimon_catalog_membership_seals s ON s.fingerprint=p.fingerprint
JOIN paimon_catalog_owners o ON o.fingerprint=p.fingerprint AND o.compaction_fingerprint=p.fingerprint
JOIN paimon_compaction_admissions compact ON compact.fingerprint=o.compaction_fingerprint
JOIN paimon_compaction_preparation_starts prepare ON prepare.fingerprint=compact.fingerprint
JOIN paimon_catalog_publications parent ON parent.fingerprint=compact.parent_fingerprint
JOIN table_control_maintenance_run r ON r.run_id=compact.run_id
-- The immutable preparation start and V254 deferred publication fence verify
-- every physical stage and independent drain at the decision. Ordinary reads
-- must not scan the complete historical task/page inventory again.
WHERE h.snapshot_id>=p.snapshot_id
  AND (p.table_uuid,p.branch,p.parent_revision,p.parent_snapshot)
      =(parent.table_uuid,parent.branch,parent.reference_revision,parent.snapshot_id)
  AND r.state='SUCCEEDED' AND r.operation IN ('COMPACT','OPTIMIZE') AND r.actor=compact.actor
  AND r.version_before=compact.version_before AND r.finished_at>=r.started_at
  AND r.details->>'maintenance_tenant'=h.tenant_id
  AND r.details->>'lease_holder'=compact.lease_holder AND r.details->>'lease_epoch'=compact.lease_epoch::text
  AND r.version_after='paimon-publication-v1:'||p.reference_revision::text||':'||p.fingerprint||':'
      ||encode(a.request_digest,'hex')||':'||encode(a.membership_digest,'hex')||':'||s.member_count::text;
