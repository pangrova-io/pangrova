-- The original preparation start is also the one-shot metadata-only recovery
-- invocation receipt. It never grants another Worker stage or a second start.
-- A sealed result still uses the existing V284 exact publication CAS.
ALTER TABLE paimon_compaction_preparation_starts
    ADD COLUMN recovery_owner VARCHAR,
    ADD COLUMN recovery_incarnation VARCHAR,
    ADD COLUMN recovery_fence BIGINT,
    ADD COLUMN recovery_holder VARCHAR,
    ADD COLUMN recovery_epoch BIGINT,
    ADD CHECK ((recovery_owner IS NULL AND recovery_incarnation IS NULL AND recovery_fence IS NULL
                AND recovery_holder IS NULL AND recovery_epoch IS NULL)
            OR (recovery_owner IS NOT NULL AND btrim(recovery_owner)<>''
                AND recovery_incarnation IS NOT NULL AND btrim(recovery_incarnation)<>''
                AND recovery_fence IS NOT NULL AND recovery_fence>0
                AND recovery_holder IS NOT NULL AND btrim(recovery_holder)<>''
                AND recovery_epoch IS NOT NULL AND recovery_epoch>0));

CREATE FUNCTION require_live_paimon_compaction_metadata_recovery(
    original_fingerprint VARCHAR, successor_owner VARCHAR, successor_incarnation VARCHAR,
    successor_fence BIGINT, successor_holder VARCHAR, successor_epoch BIGINT,
    expected_revision UUID, expected_snapshot BIGINT) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM paimon_compaction_admissions a
      JOIN paimon_catalog_owners o ON o.fingerprint=a.fingerprint AND o.compaction_fingerprint=a.fingerprint
      JOIN paimon_catalog_publications parent ON parent.fingerprint=a.parent_fingerprint
      JOIN paimon_catalog_heads h ON h.table_uuid=parent.table_uuid AND h.branch=parent.branch
      JOIN table_control_maintenance_run r ON r.run_id=a.run_id
      JOIN table_control_registry t ON t.table_id=r.table_id
      JOIN table_control_name_reservation n ON n.table_id=t.table_id
      JOIN catalog_definitions d ON d.name=h.catalog_name
      JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
      JOIN execution_anchor x ON x.execution_id=a.run_id::text
      WHERE a.fingerprint=original_fingerprint
        AND (h.reference_revision,h.snapshot_id,h.accepted_revision)=
            (expected_revision,expected_snapshot,expected_revision)
        AND (parent.reference_revision,parent.snapshot_id)=(expected_revision,expected_snapshot)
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
        RAISE EXCEPTION 'Paimon metadata recovery requires the current successor and complete original drains';
    END IF;
    IF EXISTS(SELECT 1 FROM paimon_compaction_preparation_starts s WHERE s.fingerprint=original_fingerprint
          AND ROW(s.recovery_owner,s.recovery_incarnation,s.recovery_fence,s.recovery_holder,s.recovery_epoch)
              IS DISTINCT FROM ROW(successor_owner,successor_incarnation,successor_fence,
                                   successor_holder,successor_epoch)) THEN
        RAISE EXCEPTION 'Paimon metadata recovery differs from its original one-shot preparation';
    END IF;
END $$;

-- Full physical completion and verified immutable custody are checked at this
-- one-shot start and at final V284 publication, not rescanned per metadata object.
-- No previously started original (even one with no object reservation) can
-- re-enter SDK metadata preparation. Existing live original start remains unchanged.
CREATE OR REPLACE FUNCTION guard_paimon_compaction_preparation_start() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    parent_revision UUID;
    parent_snapshot BIGINT;
BEGIN
    IF TG_OP<>'INSERT' THEN
        RAISE EXCEPTION 'Original Paimon compact preparation start is immutable';
    END IF;
    IF NEW.recovery_owner IS NULL THEN
        PERFORM require_live_paimon_compaction_preparation(NEW.fingerprint);
    ELSE
        SELECT p.reference_revision,p.snapshot_id INTO parent_revision,parent_snapshot
          FROM paimon_compaction_admissions a JOIN paimon_catalog_publications p ON p.fingerprint=a.parent_fingerprint
          WHERE a.fingerprint=NEW.fingerprint;
        IF NOT FOUND THEN RAISE EXCEPTION 'Original Paimon recovery parent is unavailable'; END IF;
        PERFORM require_live_paimon_compaction_metadata_recovery(NEW.fingerprint,
            NEW.recovery_owner,NEW.recovery_incarnation,NEW.recovery_fence,NEW.recovery_holder,NEW.recovery_epoch,
            parent_revision,parent_snapshot);
        IF EXISTS(SELECT 1 FROM paimon_compaction_preparation_starts WHERE fingerprint=NEW.fingerprint)
           OR EXISTS(SELECT 1 FROM paimon_reserved_append_objects
                     WHERE fingerprint=NEW.fingerprint AND compaction_preparation)
           OR EXISTS(SELECT 1 FROM paimon_catalog_preparations WHERE fingerprint=NEW.fingerprint)
           OR EXISTS(SELECT 1 FROM paimon_catalog_membership_seals WHERE fingerprint=NEW.fingerprint)
           OR EXISTS(SELECT 1 FROM paimon_catalog_publications WHERE fingerprint=NEW.fingerprint)
           OR EXISTS(SELECT 1 FROM paimon_reserved_append_objects o WHERE o.fingerprint=NEW.fingerprint
              AND NOT o.compaction_preparation AND
              (o.state<>'VERIFIED' OR o.object_version IS NULL OR NOT EXISTS(
                 SELECT 1 FROM paimon_compaction_stage_executions s WHERE s.issuance_event=o.compaction_issuance_event
                   AND s.fingerprint=o.fingerprint AND s.sealed_at IS NOT NULL)))
           OR EXISTS(SELECT 1 FROM paimon_compaction_stage_executions s WHERE s.fingerprint=NEW.fingerprint
              AND (s.sealed_at IS NULL OR s.output_object_count IS DISTINCT FROM
                  (SELECT count(*) FROM paimon_reserved_append_objects o
                   WHERE o.fingerprint=NEW.fingerprint AND o.compaction_issuance_event=s.issuance_event))) THEN
            RAISE EXCEPTION 'Original Paimon recovery preparation is not untouched';
        END IF;
    END IF;
    IF NOT EXISTS(SELECT 1 FROM paimon_compaction_admissions a
        WHERE a.fingerprint=NEW.fingerprint AND paimon_compaction_physical_completion(a)) THEN
        RAISE EXCEPTION 'Paimon compact preparation requires all originally sealed physical outputs and independent drains';
    END IF;
    RETURN NEW;
END $$;

-- Every metadata object and typed proposal mutation borrows the same
-- immutable invocation receipt. Ordinary compaction retains its old live fence.
CREATE FUNCTION require_live_paimon_compaction_preparation_owner(owner_fingerprint VARCHAR)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    started paimon_compaction_preparation_starts%ROWTYPE;
    parent_revision UUID;
    parent_snapshot BIGINT;
BEGIN
    SELECT * INTO started FROM paimon_compaction_preparation_starts
        WHERE fingerprint=owner_fingerprint FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Original Paimon compact preparation has not started'; END IF;
    IF started.recovery_owner IS NULL THEN
        PERFORM require_live_paimon_compaction_preparation(owner_fingerprint);
    ELSE
        SELECT p.reference_revision,p.snapshot_id INTO parent_revision,parent_snapshot
          FROM paimon_compaction_admissions a JOIN paimon_catalog_publications p ON p.fingerprint=a.parent_fingerprint
          WHERE a.fingerprint=owner_fingerprint;
        IF NOT FOUND THEN RAISE EXCEPTION 'Original Paimon recovery parent is unavailable'; END IF;
        PERFORM require_live_paimon_compaction_metadata_recovery(owner_fingerprint,
            started.recovery_owner,started.recovery_incarnation,started.recovery_fence,
            started.recovery_holder,started.recovery_epoch,parent_revision,parent_snapshot);
    END IF;
END $$;

CREATE OR REPLACE FUNCTION guard_paimon_preparation_reservation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' AND NEW.compaction_preparation IS DISTINCT FROM OLD.compaction_preparation THEN
        RAISE EXCEPTION 'Paimon reservation physical phase is immutable';
    END IF;
    IF NOT NEW.compaction_preparation THEN RETURN NEW; END IF;
    PERFORM require_live_paimon_compaction_preparation_owner(NEW.fingerprint);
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

CREATE OR REPLACE FUNCTION guard_paimon_typed_preparation_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS(SELECT 1 FROM paimon_catalog_owners o
        WHERE o.fingerprint=NEW.fingerprint AND o.compaction_fingerprint=NEW.fingerprint) THEN
        PERFORM require_live_paimon_compaction_preparation_owner(NEW.fingerprint);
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
