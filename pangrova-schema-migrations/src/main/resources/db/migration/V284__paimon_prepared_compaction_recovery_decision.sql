-- Narrow successor decision authority for a fully retained original COMPACT/OPTIMIZE
-- proposal. This grants neither stage execution, object reservation, SDK preparation
-- nor reclamation. Original V251/V256/V257 admission and physical gates remain intact.
CREATE FUNCTION require_live_paimon_compaction_recovery_decision(
    original_fingerprint VARCHAR, successor_owner VARCHAR, successor_incarnation VARCHAR,
    successor_fence BIGINT, successor_holder VARCHAR, successor_epoch BIGINT,
    expected_revision UUID, expected_snapshot BIGINT) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM paimon_compaction_admissions a
      JOIN paimon_catalog_owners o ON o.fingerprint=a.fingerprint AND o.compaction_fingerprint=a.fingerprint
      JOIN paimon_catalog_publications parent ON parent.fingerprint=a.parent_fingerprint
      JOIN paimon_catalog_preparations prepared ON prepared.fingerprint=a.fingerprint
      JOIN paimon_catalog_membership_seals seal ON seal.fingerprint=a.fingerprint
      JOIN paimon_compaction_preparation_starts started ON started.fingerprint=a.fingerprint
      JOIN paimon_catalog_heads h ON h.table_uuid=parent.table_uuid AND h.branch=parent.branch
      JOIN table_control_maintenance_run r ON r.run_id=a.run_id
      JOIN table_control_registry t ON t.table_id=r.table_id
      JOIN table_control_name_reservation n ON n.table_id=t.table_id
      JOIN catalog_definitions d ON d.name=h.catalog_name
      JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
      JOIN execution_anchor x ON x.execution_id=a.run_id::text
      WHERE a.fingerprint=original_fingerprint
        AND (prepared.table_uuid,prepared.branch,prepared.parent_revision,prepared.parent_snapshot)
            =(parent.table_uuid,parent.branch,parent.reference_revision,parent.snapshot_id)
        AND (h.reference_revision,h.snapshot_id)=(expected_revision,expected_snapshot)
        AND h.accepted_revision=expected_revision
        AND ((expected_revision,expected_snapshot)=(parent.reference_revision,parent.snapshot_id)
             OR EXISTS(SELECT 1 FROM paimon_catalog_publications accepted
                WHERE accepted.fingerprint=a.fingerprint
                  AND (accepted.reference_revision,accepted.snapshot_id)=(expected_revision,expected_snapshot)
                  AND (accepted.parent_revision,accepted.parent_snapshot)
                      =(parent.reference_revision,parent.snapshot_id)))
        AND (t.catalog_name,t.schema_name,t.table_name)=(h.catalog_name,h.schema_name,h.table_name)
        AND (t.catalog_incarnation_id,t.catalog_revision)=(h.catalog_incarnation,h.catalog_revision)
        AND t.state='ACTIVE' AND t.ownership_mode='MANAGED' AND t.format='PAIMON'
        AND t.format_table_uuid=h.table_uuid::text AND t.format_location=h.table_root
        AND (n.catalog_name,n.schema_name,n.table_name)=(h.catalog_name,h.schema_name,h.table_name)
        AND d.state='ACTIVE' AND d.deployment_use='SERVING'
        AND (d.incarnation_id,d.revision)=(h.catalog_incarnation,h.catalog_revision)
        AND (d.allowed_tenants IS NULL OR d.allowed_tenants='[]'::jsonb OR d.allowed_tenants ? h.tenant_id)
        AND r.state='RUNNING' AND r.operation IN ('COMPACT','OPTIMIZE')
        AND r.actor=a.actor AND r.version_before=a.version_before
        AND r.details->>'maintenance_tenant'=h.tenant_id
        AND r.details->>'lease_holder'=a.lease_holder AND r.details->>'lease_epoch'=a.lease_epoch::text
        AND r.details->>'compaction_execution'='WORKER'
        AND l.holder_id=successor_holder AND l.epoch=successor_epoch
        AND successor_holder<>a.lease_holder AND successor_epoch>a.lease_epoch
        AND (x.owner_id,x.owner_incarnation,x.fencing_token)
            =(successor_owner,successor_incarnation,successor_fence)
        AND x.fencing_token>(r.details->>'compaction_execution_fence')::bigint
        AND x.recovery_drain_state IN (1,2)
        AND (x.coordinator_work_token IS NULL OR x.coordinator_work_exited)
        AND paimon_compaction_physical_completion(a)
      FOR SHARE OF h,r,t,n,d,l,x;
    IF NOT FOUND OR NOT EXISTS (
        SELECT 1 FROM paimon_compaction_admissions a
        JOIN table_control_maintenance_run r ON r.run_id=a.run_id
        JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
        JOIN execution_anchor x ON x.execution_id=a.run_id::text
        WHERE a.fingerprint=original_fingerprint AND l.expires_at>clock_timestamp()
          AND x.expires_at>clock_timestamp()
          AND (l.holder_id,l.epoch)=(successor_holder,successor_epoch)
          AND (x.owner_id,x.owner_incarnation,x.fencing_token)
              =(successor_owner,successor_incarnation,successor_fence)
    ) THEN
        RAISE EXCEPTION 'Paimon recovery decision requires the exact live successor and complete original preparation';
    END IF;
END $$;

-- Preserve the existing original terminal gate. Only a terminal carrying the exact
-- successor receipt may use the separate publication-only recovery decision.
CREATE OR REPLACE FUNCTION guard_paimon_compaction_terminal_run() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    accepted paimon_catalog_publications%ROWTYPE;
    expiry TIMESTAMPTZ;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM paimon_compaction_admissions a WHERE a.run_id=OLD.run_id) THEN
        IF TG_OP='DELETE' THEN RETURN OLD; END IF;
        IF NEW.details ? 'paimon_recovery_publication' THEN
            RAISE EXCEPTION 'Paimon recovery receipt requires its original admission';
        END IF;
        RETURN NEW;
    END IF;
    SELECT p.* INTO accepted FROM paimon_compaction_admissions a
        JOIN paimon_catalog_publications p ON p.fingerprint=a.fingerprint WHERE a.run_id=OLD.run_id;
    IF NOT FOUND THEN
        IF TG_OP='DELETE' THEN RETURN OLD; END IF;
        IF NEW.state='SUCCEEDED' OR NEW.details ? 'paimon_recovery_publication' THEN
            RAISE EXCEPTION 'Retained Paimon success requires its exact accepted successor';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP='DELETE' OR OLD.state<>'RUNNING' OR ROW(OLD.run_id,OLD.table_id,OLD.operation,OLD.mode,
        OLD.version_before,OLD.actor,OLD.started_at) IS DISTINCT FROM ROW(NEW.run_id,NEW.table_id,
        NEW.operation,NEW.mode,NEW.version_before,NEW.actor,NEW.started_at)
        OR NOT (OLD.details <@ NEW.details) OR NOT paimon_compaction_terminal_matches(accepted,NEW) THEN
        RAISE EXCEPTION 'Paimon accepted maintenance terminal evidence is exact and immutable';
    END IF;
    IF NEW.details ? 'paimon_recovery_publication' THEN
        IF NEW.details->>'paimon_recovery_publication' IS DISTINCT FROM accepted.fingerprint THEN
            RAISE EXCEPTION 'Paimon recovery receipt differs from its original accepted successor';
        END IF;
        PERFORM require_live_paimon_compaction_recovery_decision(accepted.fingerprint,
            NEW.details->>'paimon_recovery_execution_owner',NEW.details->>'paimon_recovery_execution_incarnation',
            (NEW.details->>'paimon_recovery_execution_fence')::bigint,
            NEW.details->>'paimon_recovery_lease_holder',(NEW.details->>'paimon_recovery_lease_epoch')::bigint,
            accepted.reference_revision,accepted.snapshot_id);
        RETURN NEW;
    END IF;
    SELECT l.expires_at INTO expiry FROM distributed_lease l
      WHERE l.lease_key='table-maintenance:'||NEW.table_id::text
        AND l.holder_id=NEW.details->>'lease_holder' AND l.epoch::text=NEW.details->>'lease_epoch'
      FOR SHARE OF l;
    IF NOT FOUND OR expiry<=clock_timestamp() THEN
        RAISE EXCEPTION 'Paimon compaction terminal requires its unexpired original lease';
    END IF;
    RETURN NEW;
END $$;
