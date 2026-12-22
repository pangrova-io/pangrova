-- Preserve original DML, V306 Worker and V307 managed-source metadata owners.
-- The existing V244 Iceberg COMPACT operation owns only its final SDK metadata;
-- the already verified original V249/V306 data slots are never duplicated/adopted.
-- No new relation, column, persisted state or deletion authority.
CREATE FUNCTION require_iceberg_compaction_final_metadata(s write_commit_reserved_objects)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE original RECORD;
        pointer TEXT;
BEGIN
    SELECT a.run_id,p.catalog_schema,b.uri AS parent_uri,l.expires_at AS lease_expiry,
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
        AND l.holder_id=a.lease_holder AND l.epoch=a.lease_epoch
        AND x.owner_id=r.details->>'compaction_owner_id'
        AND x.owner_incarnation=r.details->>'compaction_owner_incarnation'
        AND x.fencing_token::text=r.details->>'compaction_execution_fence' AND x.recovery_drain_state<>2
        AND NOT EXISTS (SELECT 1 FROM iceberg_catalog_publications already WHERE already.fingerprint=a.fingerprint)
      FOR SHARE OF a,r,z,n,d,l,x;
    IF NOT FOUND OR original.lease_expiry<=clock_timestamp() OR original.owner_expiry<=clock_timestamp()
        OR original.deadline IS NULL
        OR to_timestamp(original.deadline::bigint / 1000.0)<=clock_timestamp()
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


CREATE OR REPLACE FUNCTION register_iceberg_write_object_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS(SELECT 1 FROM iceberg_object_owners o WHERE o.fingerprint=NEW.fingerprint
              AND o.compaction_fingerprint=NEW.fingerprint) THEN
        PERFORM require_iceberg_compaction_final_metadata(NEW);
        RETURN NEW;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM iceberg_object_owners o
                   WHERE o.fingerprint=NEW.fingerprint AND o.write_fingerprint=NEW.fingerprint) THEN
        INSERT INTO iceberg_object_owners(fingerprint,write_fingerprint)
        SELECT r.commit_fingerprint,r.commit_fingerprint FROM write_commit_receipts r
        WHERE r.commit_fingerprint=NEW.fingerprint ON CONFLICT(fingerprint) DO NOTHING;
        IF NOT EXISTS (SELECT 1 FROM iceberg_object_owners o
                       WHERE o.fingerprint=NEW.fingerprint AND o.write_fingerprint=NEW.fingerprint) THEN
            RAISE EXCEPTION 'Iceberg physical slot requires its original ordinary write owner';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION guard_write_reserved_object() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'Physical write reservation evidence has no deletion authority';
    END IF;
    IF EXISTS(SELECT 1 FROM iceberg_object_owners o
              WHERE o.fingerprint=CASE WHEN TG_OP='INSERT' THEN NEW.fingerprint ELSE OLD.fingerprint END
                AND o.compaction_fingerprint=o.fingerprint) THEN
        PERFORM require_iceberg_compaction_final_metadata(NEW);
        IF TG_OP='INSERT' THEN
            IF NEW.state<>'RESERVED' OR NEW.object_version IS NOT NULL THEN
                RAISE EXCEPTION 'Final Iceberg metadata requires its original reservation before submission';
            END IF;
        ELSIF (to_jsonb(NEW)-ARRAY['state','object_version']) IS DISTINCT FROM
              (to_jsonb(OLD)-ARRAY['state','object_version'])
            OR NOT ((OLD.state='RESERVED' AND NEW.state='STARTED')
                OR (OLD.state='STARTED' AND NEW.state='ACKNOWLEDGED')
                OR (OLD.state='ACKNOWLEDGED' AND NEW.state='VERIFIED' AND NEW.object_version=OLD.object_version))
        THEN RAISE EXCEPTION 'Invalid original Iceberg final metadata transition'; END IF;
        RETURN NEW;
    END IF;
    IF TG_OP='INSERT' THEN
        IF NOT EXISTS (
            SELECT 1 FROM write_commit_journal w
            WHERE w.query_id=NEW.execution_id AND w.commit_fingerprint=NEW.fingerprint
              AND w.tenant_id=NEW.tenant_id AND w.catalog_name=NEW.catalog_name
              AND w.table_name=NEW.schema_name||'.'||NEW.table_name
              AND w.base_snapshot_id=NEW.base_snapshot AND w.state='PENDING' AND NOT w.publication_started
        ) THEN RAISE EXCEPTION 'Physical reservation requires its pending original write'; END IF;
        IF NEW.issued_event IS NULL THEN
            IF NEW.state<>'RESERVED' OR NEW.object_version IS NOT NULL THEN
                RAISE EXCEPTION 'Physical reservation requires its pending original write';
            END IF;
        ELSE
            IF NEW.state<>'ACKNOWLEDGED' OR NEW.object_version IS NULL OR NOT EXISTS (
                SELECT 1 FROM physical_write_issuance_inventory i
                JOIN write_commit_journal w ON w.query_id=i.query_id AND w.commit_fingerprint=NEW.fingerprint
                WHERE i.event_id=NEW.issued_event AND i.query_id=NEW.execution_id
                   AND i.coordinator_id=w.owner_id AND i.owner_incarnation=w.owner_incarnation
                   AND i.owner_fencing_token=w.execution_fencing_token
                   AND i.physical_write_allocation->>'provider'='iceberg'
                   AND i.physical_write_allocation->>'tenantId'=NEW.tenant_id
                   AND i.physical_write_allocation->>'catalogName'=NEW.catalog_name
                   AND i.physical_write_allocation->>'catalogIncarnation'=NEW.catalog_incarnation
                   AND i.physical_write_allocation->>'catalogRevision'=NEW.catalog_revision::text
                   AND i.physical_write_allocation->>'targetTable'=NEW.schema_name||'.'||NEW.table_name
                   AND i.physical_write_allocation->>'baseSnapshotId'=NEW.base_snapshot::text
                   AND i.physical_write_allocation->>'writeId'=NEW.execution_id
                   AND i.physical_write_allocation->>'objectLocation'=NEW.uri
                   AND (i.retired OR EXISTS (
                        SELECT 1 FROM task_state_journal t
                        WHERE t.query_id=i.query_id AND t.task_id=i.task_id AND t.worker_id=i.worker_id
                        AND t.coordinator_id=i.coordinator_id AND t.owner_incarnation=i.owner_incarnation
                        AND t.owner_fencing_token=i.owner_fencing_token AND t.state='FINISHED' AND t.report_sequence>0))
            ) THEN RAISE EXCEPTION 'Original Worker ACK requires its exact durable issued attempt'; END IF;
        END IF;
        RETURN NEW;
    END IF;
    IF ROW(NEW.reservation,NEW.fingerprint,NEW.execution_id,NEW.tenant_id,NEW.catalog_name,
           NEW.catalog_incarnation,NEW.catalog_revision,NEW.schema_name,NEW.table_name,NEW.control_table_id,
           NEW.format_table_uuid,NEW.base_snapshot,NEW.provider,NEW.storage_scope,NEW.table_root,
           NEW.uri,NEW.object_key,NEW.bytes,NEW.sha256,NEW.issued_event)
        IS DISTINCT FROM ROW(OLD.reservation,OLD.fingerprint,OLD.execution_id,OLD.tenant_id,OLD.catalog_name,
           OLD.catalog_incarnation,OLD.catalog_revision,OLD.schema_name,OLD.table_name,OLD.control_table_id,
           OLD.format_table_uuid,OLD.base_snapshot,OLD.provider,OLD.storage_scope,OLD.table_root,
           OLD.uri,OLD.object_key,OLD.bytes,OLD.sha256,OLD.issued_event)
        OR NOT ((OLD.state='RESERVED' AND NEW.state='STARTED' AND EXISTS (
                    SELECT 1 FROM write_commit_journal w
                    WHERE w.query_id=OLD.execution_id AND w.commit_fingerprint=OLD.fingerprint
                        AND w.state='PENDING' AND NOT w.publication_started))
            OR (OLD.state='STARTED' AND NEW.state='ACKNOWLEDGED')
            OR (OLD.state='ACKNOWLEDGED' AND NEW.state='VERIFIED' AND NEW.object_version=OLD.object_version))
    THEN RAISE EXCEPTION 'Illegal physical write reservation transition'; END IF;
    RETURN NEW;
END;
$$;

-- Same existing finite original working budget and publication member cap.
-- Original stage and managed-source inventory triggers remain unchanged.
CREATE FUNCTION require_iceberg_final_metadata_inventory() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE original RECORD;
        reserved RECORD;
BEGIN
    FOR original IN SELECT DISTINCT s.fingerprint,(r.details->>'compaction_working_bytes')::numeric AS byte_limit
        FROM inserted_iceberg_metadata s JOIN iceberg_object_owners o USING(fingerprint)
        JOIN iceberg_compaction_admissions a ON a.fingerprint=o.compaction_fingerprint
        JOIN table_control_maintenance_run r ON r.run_id=a.run_id
    LOOP
        PERFORM 1 FROM iceberg_object_owners WHERE fingerprint=original.fingerprint FOR UPDATE;
        SELECT count(*) AS files,COALESCE(sum(bytes),0) AS bytes INTO reserved
            FROM write_commit_reserved_objects WHERE fingerprint=original.fingerprint;
        IF original.byte_limit IS NULL OR original.byte_limit<=0
           OR reserved.files>100000 OR reserved.bytes>original.byte_limit THEN
            RAISE EXCEPTION 'Final Iceberg metadata exceeds its original finite publication resources';
        END IF;
    END LOOP;
    RETURN NULL;
END $$;
CREATE TRIGGER iceberg_final_metadata_inventory AFTER INSERT ON write_commit_reserved_objects
    REFERENCING NEW TABLE AS inserted_iceberg_metadata
    FOR EACH STATEMENT EXECUTE FUNCTION require_iceberg_final_metadata_inventory();

-- The existing V249/V306 slot retains its immutable identity. Resolve only the actual original
-- verified data result of the exact recorded Iceberg COMPACT operation; never reinterpret the
-- stage's metadata descriptor as a table data member.
CREATE FUNCTION iceberg_original_compaction_data_uuid(compaction_fingerprint VARCHAR, data_slot UUID)
RETURNS UUID LANGUAGE sql STABLE AS $$
    SELECT b.format_table_uuid
    FROM iceberg_compaction_admissions a
    JOIN iceberg_catalog_publications parent ON parent.fingerprint=a.parent_fingerprint
    JOIN write_commit_reserved_objects b ON b.reservation=parent.metadata_slot
    JOIN table_control_maintenance_run r ON r.run_id=a.run_id
    JOIN compaction_group_attempts g ON g.run_id=a.run_id
    JOIN compaction_pages p ON p.run_id=g.run_id AND p.page_ordinal=g.page_ordinal
    JOIN compaction_group_worker_issuances i ON i.run_id=g.run_id
       AND i.page_ordinal=g.page_ordinal AND i.group_ordinal=g.group_ordinal
    JOIN iceberg_object_owners o ON o.maintenance_issuance_event=i.issuance_event_id
        AND o.fingerprint=i.attempt_sha256
    JOIN write_commit_reserved_objects s ON s.fingerprint=o.fingerprint
    WHERE a.fingerprint=$1 AND s.reservation=$2
      AND b.state='VERIFIED' AND s.state='VERIFIED' AND s.format_table_uuid IS NULL
      AND s.base_snapshot IS NULL AND s.issued_event IS NULL
      AND s.execution_id=a.run_id::text AND s.control_table_id=b.control_table_id
      AND s.tenant_id=b.tenant_id AND s.catalog_name=b.catalog_name
      AND s.catalog_incarnation=b.catalog_incarnation AND s.catalog_revision=b.catalog_revision
      AND s.schema_name=b.schema_name AND s.table_name=b.table_name
      AND s.provider=b.provider AND s.storage_scope=b.storage_scope AND s.table_root=b.table_root
      AND o.maintenance_scope_sha256=b.storage_scope
      AND r.table_id=b.control_table_id AND r.actor=a.actor AND r.version_before=a.version_before
      AND r.details->>'maintenance_tenant'=b.tenant_id
      AND g.worker_holder=a.lease_holder AND g.worker_epoch=a.lease_epoch AND g.attempt_id=i.issuance_event_id
      AND g.settled_at IS NOT NULL AND p.settled_at IS NOT NULL AND i.drained_at IS NOT NULL
      AND p.page_content#>>'{cursor,plan,table,format}'='ICEBERG'
      AND p.page_content#>>'{cursor,plan,table,formatTableUuid}'=b.format_table_uuid::text
      AND p.page_content#>>'{cursor,plan,table,location}'=b.table_root
      AND p.page_content#>>'{cursor,plan,source,token}'=a.version_before
      AND left(s.uri,length(s.table_root||'/data/compact-'||g.attempt_id::text||'-'))
          =s.table_root||'/data/compact-'||g.attempt_id::text||'-'
      AND EXISTS (
          SELECT 1 FROM write_commit_reserved_objects descriptor
          WHERE descriptor.fingerprint=o.fingerprint AND descriptor.state='VERIFIED'
            AND descriptor.uri=b.table_root||'/_pangrova/maintenance/'||g.attempt_id::text||'.iceberg'
            AND descriptor.uri=(g.receipt_reference::jsonb)->>'uri'
            AND descriptor.object_version=(g.receipt_reference::jsonb)->>'version'
            AND encode(descriptor.sha256,'hex')=(g.receipt_reference::jsonb)->>'sha256')
      AND EXISTS (
          SELECT 1 FROM task_state_journal t WHERE t.query_id=i.run_id::text AND t.task_id=i.task_id
            AND t.compaction_stage_output->>'issuanceEventId'=i.issuance_event_id::text
            AND (t.compaction_stage_output->>'receiptReference',
                 t.compaction_stage_output->>'outputInventorySha256',
                 (t.compaction_stage_output->>'outputFiles')::integer,
                 (t.compaction_stage_output->>'outputBytes')::bigint)
              =(g.receipt_reference,g.output_inventory_sha256::text,g.output_file_count,g.output_bytes))
$$;

-- Accepted original lineage is immutable even when a later ordinary APPEND inherits the member.
-- This resolves the original typed physical member without accepting a null format table identity.
CREATE FUNCTION iceberg_accepted_compaction_data_uuid(data_slot UUID)
RETURNS UUID LANGUAGE sql STABLE AS $$
    SELECT iceberg_original_compaction_data_uuid(a.fingerprint,$1)
    FROM write_commit_reserved_objects s
    JOIN iceberg_object_owners o ON o.fingerprint=s.fingerprint
    JOIN compaction_group_worker_issuances i ON i.issuance_event_id=o.maintenance_issuance_event
    JOIN iceberg_compaction_admissions a ON a.run_id=i.run_id
    JOIN iceberg_catalog_publications accepted ON accepted.fingerprint=a.fingerprint
    JOIN iceberg_catalog_publication_members m ON m.fingerprint=a.fingerprint AND m.reservation=s.reservation
    JOIN table_control_maintenance_run r ON r.run_id=a.run_id
    WHERE s.reservation=$1 AND iceberg_compaction_terminal_matches(accepted,r)
$$;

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
    PERFORM require_iceberg_compaction_final_metadata(s)
        FROM write_commit_reserved_objects s WHERE s.reservation=(accepted_row).metadata_slot;
    IF EXISTS (SELECT 1 FROM write_commit_reserved_objects s
               WHERE s.fingerprint=(accepted_row).fingerprint AND s.state<>'VERIFIED')
    THEN RAISE EXCEPTION 'Iceberg compaction final metadata is not completely verified'; END IF;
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
        JOIN write_commit_reserved_objects final_slot ON final_slot.reservation=a.metadata_slot
        WHERE a.fingerprint=NEW.fingerprint AND r.state='RUNNING'
          AND s.state='VERIFIED'
          AND (s.fingerprint=a.fingerprint OR EXISTS (
              SELECT 1 FROM iceberg_catalog_publication_members p
              WHERE p.fingerprint=a.parent_fingerprint AND p.reservation=s.reservation)
              OR iceberg_original_compaction_data_uuid(a.fingerprint,s.reservation)=final_slot.format_table_uuid)
    ) THEN RAISE EXCEPTION 'Iceberg member must inherit or originate in the same verified publication'; END IF;
    RETURN NEW;
END;
$$;

