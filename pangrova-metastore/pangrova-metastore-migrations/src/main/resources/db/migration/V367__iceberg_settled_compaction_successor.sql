-- A second coordinator can publish only a completely settled original Iceberg COMPACT.
-- The original admission, Worker grants and stage evidence stay immutable. The selector
-- is transaction-local. Each metadata write and CAS rechecks both live backend grants.
CREATE FUNCTION iceberg_compaction_successor_active(original_run UUID) RETURNS BOOLEAN
LANGUAGE plpgsql AS $$
DECLARE
    selected JSONB := NULLIF(current_setting('pangrova.iceberg_successor', true),'')::jsonb;
    locked RECORD;
BEGIN
    IF selected IS NULL OR selected->>'run' IS DISTINCT FROM original_run::text THEN RETURN FALSE; END IF;
    SELECT x.expires_at AS owner_expiry, l.expires_at AS lease_expiry
    INTO locked FROM iceberg_compaction_admissions a
    JOIN table_control_maintenance_run r ON r.run_id=a.run_id
    JOIN execution_anchor x ON x.execution_id=r.run_id::text
    JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
    WHERE a.run_id=original_run AND r.state='RUNNING' AND r.operation='COMPACT'
      AND r.details->>'compaction_execution'='WORKER' AND r.actor=a.actor
      AND r.version_before=a.version_before AND r.details->>'lease_holder'=a.lease_holder
      AND r.details->>'lease_epoch'=a.lease_epoch::text
      AND x.owner_id=selected->>'owner' AND x.owner_incarnation=selected->>'incarnation'
      AND x.fencing_token::text=selected->>'fence' AND x.recovery_drain_state=1
      AND x.fencing_token>(r.details->>'compaction_execution_fence')::bigint
      AND (x.coordinator_work_token IS NULL OR x.coordinator_work_exited)
      AND l.epoch>a.lease_epoch AND l.holder_id<>a.lease_holder
      AND l.holder_id=selected->>'holder' AND l.epoch::text=selected->>'epoch'
      AND l.holder_id ~ ('^compaction-recovery:'||x.fencing_token::text||':[0-9a-f-]{36}$')
    FOR SHARE OF r,x,l;
    RETURN COALESCE(FOUND AND locked.owner_expiry>clock_timestamp() AND locked.lease_expiry>clock_timestamp()
        AND to_timestamp((selected->>'deadline')::bigint / 1000.0)>clock_timestamp()
        AND to_timestamp((selected->>'deadline')::bigint / 1000.0)<=locked.owner_expiry, FALSE);
END $$;

-- Preserve all of the original membership, physical settlement and SDK pointer predicates.
CREATE OR REPLACE FUNCTION require_iceberg_compaction_final_metadata(s write_commit_reserved_objects)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE original RECORD;
        pointer TEXT;
BEGIN
    SELECT a.run_id,p.catalog_schema,b.uri AS parent_uri,l.expires_at AS lease_expiry,
           iceberg_compaction_successor_active(a.run_id) AS successor,
           r.details->>'compaction_owner_id' AS owner_id,
           r.details->>'compaction_owner_incarnation' AS owner_incarnation,
           r.details->>'compaction_execution_fence' AS execution_fence,
           x.expires_at AS owner_expiry,r.details->>'compaction_deadline_ms' AS deadline
      INTO original
      FROM iceberg_compaction_admissions a
      JOIN iceberg_object_owners o ON o.compaction_fingerprint=a.fingerprint AND o.fingerprint=a.fingerprint
      JOIN iceberg_catalog_publications p ON p.fingerprint=a.parent_fingerprint
      JOIN write_commit_reserved_objects b ON b.reservation=p.metadata_slot
      JOIN table_control_maintenance_run r ON r.run_id=a.run_id
      JOIN table_control_registry z ON z.table_id=r.table_id
      JOIN table_control_name_reservation n ON n.table_id=z.table_id
      JOIN catalog_definitions d ON d.name=z.catalog_name
      JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
      JOIN execution_anchor x ON x.execution_id=r.run_id::text
      WHERE a.fingerprint=(s).fingerprint AND (s).execution_id=a.run_id::text
        AND (s).control_table_id=z.table_id AND (s).format_table_uuid=b.format_table_uuid
        AND (s).base_snapshot=p.snapshot_id AND b.state='VERIFIED'
        AND (s).control_table_id=b.control_table_id AND (s).tenant_id=b.tenant_id
        AND (s).catalog_name=b.catalog_name AND (s).catalog_incarnation=b.catalog_incarnation
        AND (s).catalog_revision=b.catalog_revision AND (s).schema_name=b.schema_name
        AND (s).table_name=b.table_name AND (s).provider=b.provider
        AND (s).storage_scope=b.storage_scope AND (s).table_root=b.table_root
        AND z.state='ACTIVE' AND z.ownership_mode='MANAGED' AND z.format='ICEBERG'
        AND z.format_table_uuid=b.format_table_uuid::text AND z.format_location=b.table_root
        AND z.catalog_name=b.catalog_name AND z.catalog_incarnation_id=b.catalog_incarnation
        AND z.catalog_revision=b.catalog_revision AND z.schema_name=b.schema_name AND z.table_name=b.table_name
        AND z.catalog_name=n.catalog_name AND z.schema_name=n.schema_name AND z.table_name=n.table_name
        AND z.version_token=a.version_before
        AND d.state='ACTIVE' AND d.provider='iceberg' AND d.incarnation_id=z.catalog_incarnation_id
        AND d.revision=z.catalog_revision
        AND r.state='RUNNING' AND r.operation='COMPACT' AND r.actor=a.actor
        AND r.version_before=a.version_before AND r.details->>'maintenance_tenant'=(s).tenant_id
        AND r.details->>'compaction_execution'='WORKER'
        AND r.details->>'lease_holder'=a.lease_holder AND r.details->>'lease_epoch'=a.lease_epoch::text
        AND ((l.holder_id=a.lease_holder AND l.epoch=a.lease_epoch
        AND x.owner_id=r.details->>'compaction_owner_id'
        AND x.owner_incarnation=r.details->>'compaction_owner_incarnation'
        AND x.fencing_token::text=r.details->>'compaction_execution_fence' AND x.recovery_drain_state<>2)
          OR iceberg_compaction_successor_active(a.run_id))
        AND NOT EXISTS (SELECT 1 FROM iceberg_catalog_publications already WHERE already.fingerprint=a.fingerprint)
      FOR SHARE OF a,r,z,n,d,l,x;
    IF NOT FOUND OR original.lease_expiry<=clock_timestamp() OR original.owner_expiry<=clock_timestamp()
        OR original.deadline IS NULL
        OR (NOT original.successor AND to_timestamp(original.deadline::bigint / 1000.0)<=clock_timestamp())
        OR (s).issued_event IS NOT NULL OR (s).bytes<=0
        OR left((s).uri,length((s).table_root)+10)<>(s).table_root||'/metadata/'
        OR (s).object_key<>regexp_replace((s).uri,'^[a-z0-9]+://[^/]+/','')
    THEN RAISE EXCEPTION 'Final Iceberg metadata requires the current original COMPACT owner'; END IF;
    EXECUTE format('SELECT metadata_location FROM %I.iceberg_tables WHERE catalog_name=$1 '
                   'AND table_namespace=$2 AND table_name=$3 '
                   'AND (iceberg_type=''TABLE'' OR iceberg_type IS NULL) FOR SHARE',original.catalog_schema)
      INTO STRICT pointer USING (s).catalog_name,(s).schema_name,(s).table_name;
    IF pointer IS DISTINCT FROM original.parent_uri
       OR EXISTS (SELECT 1 FROM compaction_prepared_plan_pages p WHERE p.run_id=original.run_id)
       OR NOT EXISTS (SELECT 1 FROM compaction_pages p WHERE p.run_id=original.run_id
                       AND p.page_content->'next'='null'::jsonb AND p.settled_at IS NOT NULL)
       OR EXISTS (SELECT 1 FROM compaction_pages p WHERE p.run_id=original.run_id AND p.settled_at IS NULL)
       OR NOT EXISTS (SELECT 1 FROM compaction_group_attempts g WHERE g.run_id=original.run_id)
       OR EXISTS (
           SELECT 1 FROM compaction_group_attempts g
           JOIN compaction_pages p USING(run_id,page_ordinal)
           LEFT JOIN compaction_group_worker_issuances i USING(run_id,page_ordinal,group_ordinal)
           LEFT JOIN iceberg_object_owners o ON o.maintenance_issuance_event=i.issuance_event_id
                AND o.fingerprint=i.attempt_sha256
           WHERE g.run_id=original.run_id AND (
               g.settled_at IS NULL OR i.drained_at IS NULL OR i.issuance_event_id IS DISTINCT FROM g.attempt_id
               OR (original.successor AND (i.coordinator_fencing_token::text IS DISTINCT FROM original.execution_fence
                   OR i.coordinator_incarnation IS DISTINCT FROM original.owner_incarnation
                   OR i.coordinator_id IS DISTINCT FROM original.owner_id))
               OR o.fingerprint IS NULL OR o.maintenance_scope_sha256 IS DISTINCT FROM (s).storage_scope
               OR p.page_content#>>'{cursor,plan,table,formatTableUuid}' IS DISTINCT FROM (s).format_table_uuid::text
               OR p.page_content#>>'{cursor,plan,table,format}' IS DISTINCT FROM 'ICEBERG'
               OR p.page_content#>>'{cursor,plan,table,location}' IS DISTINCT FROM (s).table_root
               OR NOT EXISTS (
                   SELECT 1 FROM task_state_journal t WHERE t.query_id=i.run_id::text AND t.task_id=i.task_id
                    AND t.compaction_stage_output->>'issuanceEventId'=i.issuance_event_id::text
                    AND (t.compaction_stage_output->>'receiptReference',
                         t.compaction_stage_output->>'outputInventorySha256',
                         (t.compaction_stage_output->>'outputFiles')::integer,
                         (t.compaction_stage_output->>'outputBytes')::bigint)
                      =(g.receipt_reference,g.output_inventory_sha256::text,g.output_file_count,g.output_bytes))
               OR NOT EXISTS (
                   SELECT 1 FROM write_commit_reserved_objects descriptor
                   WHERE descriptor.fingerprint=o.fingerprint AND descriptor.state='VERIFIED'
                    AND descriptor.uri=(s).table_root||'/_pangrova/maintenance/'||g.attempt_id::text||'.iceberg'
                    AND descriptor.uri=(g.receipt_reference::jsonb)->>'uri'
                    AND descriptor.object_version=(g.receipt_reference::jsonb)->>'version'
                    AND encode(descriptor.sha256,'hex')=(g.receipt_reference::jsonb)->>'sha256')
               OR EXISTS (SELECT 1 FROM write_commit_reserved_objects v
                          WHERE v.fingerprint=o.fingerprint AND v.state<>'VERIFIED')
               OR (SELECT count(*) FROM write_commit_reserved_objects v
                   WHERE v.fingerprint=o.fingerprint) IS DISTINCT FROM g.output_file_count::bigint
               OR (SELECT sum(v.bytes) FROM write_commit_reserved_objects v
                   WHERE v.fingerprint=o.fingerprint) IS DISTINCT FROM g.output_bytes::numeric))
    THEN RAISE EXCEPTION 'Final Iceberg metadata requires the complete original verified settled plan'; END IF;
END $$;

CREATE OR REPLACE FUNCTION require_iceberg_compaction_publication(accepted_row iceberg_catalog_publications)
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
        AND ((l.holder_id=a.lease_holder AND l.epoch=a.lease_epoch)
          OR iceberg_compaction_successor_active(a.run_id))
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
    PERFORM require_iceberg_compaction_final_metadata(s)
        FROM write_commit_reserved_objects s WHERE s.reservation=(accepted_row).metadata_slot;
    IF EXISTS (SELECT 1 FROM write_commit_reserved_objects s
               WHERE s.fingerprint=(accepted_row).fingerprint AND s.state<>'VERIFIED')
    THEN RAISE EXCEPTION 'Iceberg compaction final metadata is not completely verified'; END IF;
END;
$$;

CREATE OR REPLACE FUNCTION guard_iceberg_compaction_terminal_run() RETURNS trigger LANGUAGE plpgsql AS $$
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
    IF iceberg_compaction_successor_active(OLD.run_id) THEN
        NEW.details:=NEW.details||jsonb_build_object('iceberg_recovery_publication',
            current_setting('pangrova.iceberg_successor'));
        RETURN NEW;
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

CREATE OR REPLACE FUNCTION confirm_iceberg_compaction_recovery_drained(
    original_run UUID, successor_owner VARCHAR, successor_incarnation VARCHAR, successor_fence BIGINT)
RETURNS BOOLEAN LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM execution_anchor x WHERE x.execution_id=original_run::text
        AND (x.owner_id,x.owner_incarnation,x.fencing_token)
            =(successor_owner,successor_incarnation,successor_fence)
        AND x.recovery_drain_state IN (1,2)
        AND (x.coordinator_work_token IS NULL OR x.coordinator_work_exited)
        FOR UPDATE;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    IF NOT EXISTS (
        SELECT 1 FROM iceberg_compaction_admissions a
        JOIN table_control_maintenance_run r ON r.run_id=a.run_id
        LEFT JOIN iceberg_catalog_publications accepted ON accepted.fingerprint=a.fingerprint
        WHERE a.run_id=original_run AND r.details->>'compaction_execution'='WORKER'
          AND successor_fence>(r.details->>'compaction_execution_fence')::bigint
          AND ((r.state='SUCCEEDED' AND accepted.fingerprint IS NOT NULL
                AND iceberg_compaction_terminal_matches(accepted,r)
                AND EXISTS (SELECT 1 FROM compaction_group_attempts WHERE run_id=original_run)
                AND NOT EXISTS (SELECT 1 FROM compaction_pages WHERE run_id=original_run AND settled_at IS NULL)
                AND NOT EXISTS (
                    SELECT 1 FROM compaction_group_attempts g
                    LEFT JOIN compaction_group_worker_issuances i USING(run_id,page_ordinal,group_ordinal)
                    WHERE g.run_id=original_run AND (g.settled_at IS NULL OR i.drained_at IS NULL
                       OR i.issuance_event_id IS DISTINCT FROM g.attempt_id
                       OR i.coordinator_fencing_token::text IS DISTINCT FROM r.details->>'compaction_execution_fence'
                       OR i.coordinator_incarnation IS DISTINCT FROM r.details->>'compaction_owner_incarnation'
                       OR i.coordinator_id IS DISTINCT FROM r.details->>'compaction_owner_id')))
               OR (r.state='SKIPPED' AND accepted.fingerprint IS NULL
                   AND iceberg_compaction_no_rewrite_matches(a,r)))
    ) THEN RETURN FALSE; END IF;
    -- A generic query, pending write, retained scan or remote exchange cannot be
    -- retired through the compaction-only proof. Every existing task event must
    -- belong to an exact original durably settled Worker group.
    IF EXISTS(SELECT 1 FROM query_state_journal WHERE query_id=original_run::text)
       OR EXISTS(SELECT 1 FROM write_commit_journal WHERE query_id=original_run::text)
       OR EXISTS(SELECT 1 FROM managed_source_task_read_roots WHERE execution_id=original_run::text)
       OR EXISTS(SELECT 1 FROM write_commit_receipts WHERE query_id=original_run::text)
       OR EXISTS(SELECT 1 FROM query_evidence_retention WHERE execution_id=original_run::text)
       OR EXISTS(SELECT 1 FROM materialization.reader_pins WHERE reader_kind='QUERY' AND reader_id=original_run::text)
       OR EXISTS(SELECT 1 FROM task_state_journal j WHERE j.query_id=original_run::text
           AND NOT EXISTS(
               SELECT 1 FROM compaction_group_worker_issuances i
               JOIN compaction_group_attempts g USING(run_id,page_ordinal,group_ordinal)
               WHERE i.run_id=original_run AND i.task_id=j.task_id AND i.worker_id=j.worker_id
                 AND i.coordinator_id=j.coordinator_id AND i.coordinator_incarnation=j.owner_incarnation
                 AND i.coordinator_fencing_token=j.owner_fencing_token
                 AND i.coordinator_fencing_token<successor_fence
                 AND i.drained_at IS NOT NULL AND g.settled_at IS NOT NULL
                 AND (j.admission_seal IS NULL OR j.event_id=i.issuance_event_id))) THEN
        RETURN FALSE;
    END IF;
    IF to_regclass('shuffle.shuffle_query_scope') IS NOT NULL THEN
        IF EXISTS(SELECT 1 FROM shuffle.shuffle_query_scope WHERE query_id=original_run::text) THEN
            RETURN FALSE;
        END IF;
    END IF;
    IF to_regclass('shuffle.shuffle_cleanup_intent') IS NOT NULL THEN
        IF EXISTS(SELECT 1 FROM shuffle.shuffle_cleanup_intent WHERE query_id=original_run::text) THEN
            RETURN FALSE;
        END IF;
    END IF;
    UPDATE execution_anchor SET recovery_drain_state=2
        WHERE execution_id=original_run::text
          AND (owner_id,owner_incarnation,fencing_token)=(successor_owner,successor_incarnation,successor_fence)
          AND recovery_drain_state IN (1,2) AND expires_at>clock_timestamp();
    RETURN FOUND;
END $$;
