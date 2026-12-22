-- One original, issued ordinary Lance file may reuse the existing physical
-- owner/slot ledger before its final logical commit fingerprint is available.
-- No new relation, state, deletion authority, or compatible provider substitution.
ALTER TABLE iceberg_object_owners
    ADD COLUMN worker_write_issuance_event UUID UNIQUE,
    ADD COLUMN worker_write_scope_sha256 VARCHAR(64),
    ADD COLUMN worker_write_source_sha256 VARCHAR(64),
    ADD COLUMN worker_write_authorization_sha256 VARCHAR(64),
    ADD COLUMN worker_write_principal TEXT,
    ADD COLUMN worker_write_file_bytes BIGINT,
    ADD COLUMN worker_write_deadline_ms BIGINT,
    DROP CONSTRAINT physical_object_owner_domain,
    DROP CONSTRAINT physical_object_owner_identity,
    ADD CONSTRAINT physical_object_owner_domain CHECK (
        num_nonnulls(write_fingerprint,compaction_fingerprint,maintenance_issuance_event,
                    maintenance_publication_fingerprint,worker_write_issuance_event)=1),
    ADD CONSTRAINT ordinary_worker_object_owner_facts CHECK (
        (worker_write_issuance_event IS NULL AND num_nonnulls(worker_write_scope_sha256,
            worker_write_source_sha256,worker_write_authorization_sha256,worker_write_principal,
            worker_write_file_bytes,worker_write_deadline_ms)=0)
        OR (worker_write_issuance_event IS NOT NULL AND num_nonnulls(worker_write_scope_sha256,
            worker_write_source_sha256,worker_write_authorization_sha256,worker_write_principal,
            worker_write_file_bytes,worker_write_deadline_ms)=6
            AND worker_write_scope_sha256 ~ '^[0-9a-f]{64}$'
            AND worker_write_source_sha256 ~ '^[0-9a-f]{64}$'
            AND worker_write_authorization_sha256 ~ '^[0-9a-f]{64}$'
            AND octet_length(worker_write_principal) BETWEEN 1 AND 256
            AND worker_write_file_bytes BETWEEN 1 AND 67108864 AND worker_write_deadline_ms>0)),
    ADD CONSTRAINT physical_object_owner_identity CHECK (
        (worker_write_issuance_event IS NULL AND maintenance_issuance_event IS NULL
            AND maintenance_publication_fingerprint IS NULL AND maintenance_scope_sha256 IS NULL
            AND fingerprint=COALESCE(write_fingerprint,compaction_fingerprint))
        OR (maintenance_issuance_event IS NOT NULL AND maintenance_scope_sha256 IS NOT NULL
            AND maintenance_scope_sha256 ~ '^[0-9a-f]{64}$')
        OR (maintenance_publication_fingerprint IS NOT NULL AND maintenance_scope_sha256 IS NOT NULL
            AND maintenance_scope_sha256 ~ '^[0-9a-f]{64}$' AND fingerprint=maintenance_publication_fingerprint)
        OR (worker_write_issuance_event IS NOT NULL AND maintenance_scope_sha256 IS NULL));

-- V156 is an immutable live+retired inventory (not a foreign-key table).
-- This live original admission check never authorizes a new or retired task.
-- The host independently compares canonical request/authorization and actual
-- managed filesystem scope, and revalidates its original principal each time.
CREATE FUNCTION require_live_ordinary_dataset_owner(o iceberg_object_owners)
RETURNS TABLE (execution TEXT, tenant TEXT, catalog TEXT, incarnation TEXT, revision BIGINT,
               schema_name TEXT, table_name TEXT, control_table UUID, root TEXT, uri TEXT)
LANGUAGE plpgsql AS $$
BEGIN
    RETURN QUERY
        SELECT t.query_id::text,h.tenant_id,h.catalog_name,h.catalog_incarnation,d.revision,
               h.schema_name,h.table_name,z.table_id,h.dataset_uri,
               t.physical_write_allocation->>'objectLocation'
        FROM task_state_journal t
        JOIN execution_anchor x ON x.execution_id=t.query_id
        JOIN query_state_journal q ON q.query_id=t.query_id AND q.state='QUEUED'
            AND q.principal=(o).worker_write_principal AND q.idempotency_key_digest IS NOT NULL
        JOIN catalog_definitions d ON d.name=t.physical_write_allocation->>'catalogName'
        JOIN managed_source_heads h ON h.catalog_name=d.name AND h.catalog_incarnation=d.incarnation_id
            AND h.tenant_id=t.physical_write_allocation->>'tenantId'
            AND d.name||'.'||h.schema_name||'.'||h.table_name=t.physical_write_allocation->>'targetTable'
        JOIN table_control_registry z ON z.catalog_name=h.catalog_name AND z.schema_name=h.schema_name
            AND z.table_name=h.table_name AND z.format_table_uuid=h.table_id AND z.format_location=h.dataset_uri
        JOIN table_control_name_reservation n ON n.table_id=z.table_id AND n.catalog_name=z.catalog_name
            AND n.schema_name=z.schema_name AND n.table_name=z.table_name
        JOIN worker_registry w ON w.worker_id=t.worker_id AND w.host=t.worker_host AND w.http_port=t.worker_http_port
        WHERE t.event_id=(o).worker_write_issuance_event AND t.state='SCHEDULED' AND t.report_sequence=0
          AND t.recovery_drain_receipt IS NULL AND t.admission_seal IS NOT NULL
          AND encode(sha256(t.admission_seal),'hex')=(o).fingerprint
          AND t.physical_write_allocation->>'provider'='lance'
          AND t.physical_write_allocation->>'catalogIncarnation'=d.incarnation_id
          AND t.physical_write_allocation->>'catalogRevision'=d.revision::text
          AND NOT (t.physical_write_allocation ? 'outputLocations')
          AND t.physical_write_allocation->>'baseSnapshotId'=h.visible_version::text
          AND encode(sha256(h.payload),'hex')=(o).worker_write_source_sha256
          AND d.state='ACTIVE' AND d.provider='lance'
          AND (d.allowed_tenants IS NULL OR d.allowed_tenants='[]'::jsonb OR d.allowed_tenants ? h.tenant_id)
          AND z.state='ACTIVE' AND z.ownership_mode='MANAGED' AND z.format='LANCE'
          AND z.catalog_incarnation_id=d.incarnation_id AND z.catalog_revision=d.revision
          AND h.dataset_uri LIKE 'oss://%'
          AND left(t.physical_write_allocation->>'objectLocation',length(h.dataset_uri)+6)=h.dataset_uri||'/data/'
          AND x.owner_id=t.coordinator_id AND x.owner_incarnation=t.owner_incarnation
          AND x.fencing_token=t.owner_fencing_token AND x.recovery_drain_state<>2
          AND x.expires_at>clock_timestamp()
          AND extract(epoch FROM clock_timestamp())*1000<(o).worker_write_deadline_ms
          AND NOT EXISTS (SELECT 1 FROM task_state_journal terminal
              WHERE terminal.query_id=t.query_id AND terminal.task_id=t.task_id
                AND terminal.owner_incarnation=t.owner_incarnation
                AND terminal.owner_fencing_token=t.owner_fencing_token
                AND terminal.report_sequence>0 AND terminal.state IN ('FINISHED','FAILED','CANCELLED'))
        FOR SHARE OF t,x,q,d,h,z,n,w;
    IF NOT FOUND THEN RAISE EXCEPTION 'Ordinary data slot requires its exact live original Worker issuance'; END IF;
END $$;

CREATE FUNCTION guard_ordinary_dataset_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.worker_write_issuance_event IS NOT NULL THEN
        PERFORM require_live_ordinary_dataset_owner(NEW);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER ordinary_dataset_owner_insert BEFORE INSERT ON iceberg_object_owners
    FOR EACH ROW EXECUTE FUNCTION guard_ordinary_dataset_owner();

CREATE FUNCTION require_original_ordinary_dataset_slot(s write_commit_reserved_objects,o iceberg_object_owners)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE original RECORD;
BEGIN
    SELECT * INTO STRICT original FROM require_live_ordinary_dataset_owner(o);
    IF (s).format_table_uuid IS NOT NULL OR (s).base_snapshot IS NOT NULL OR (s).issued_event IS NOT NULL
        OR (s).execution_id IS DISTINCT FROM original.execution OR (s).tenant_id IS DISTINCT FROM original.tenant
        OR (s).catalog_name IS DISTINCT FROM original.catalog OR (s).catalog_incarnation IS DISTINCT FROM original.incarnation
        OR (s).catalog_revision IS DISTINCT FROM original.revision
        OR (s).schema_name IS DISTINCT FROM original.schema_name OR (s).table_name IS DISTINCT FROM original.table_name
        OR (s).control_table_id IS DISTINCT FROM original.control_table
        OR (s).table_root IS DISTINCT FROM original.root OR (s).uri IS DISTINCT FROM original.uri
        OR (s).storage_scope IS DISTINCT FROM (o).worker_write_scope_sha256 OR (s).provider<>'OSS'
        OR (s).object_key IS DISTINCT FROM regexp_replace((s).uri,'^oss://[^/]+/','')
        OR (s).bytes NOT BETWEEN 1 AND (o).worker_write_file_bytes
    THEN RAISE EXCEPTION 'Ordinary data slot differs from its original bounded managed file'; END IF;
END $$;

-- Retain the exact V307 maintenance branches and V192/V196/V245/V308
-- ordinary Iceberg trigger logic; dispatch managed slots from the immutable owner.
ALTER FUNCTION guard_maintenance_object_slot() RENAME TO guard_managed_object_slot;
CREATE OR REPLACE FUNCTION guard_managed_object_slot() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE owner_row iceberg_object_owners%ROWTYPE;
        original table_control_registry%ROWTYPE;
        publication managed_source_publications%ROWTYPE;
        run_table uuid;
BEGIN
    SELECT * INTO owner_row FROM iceberg_object_owners WHERE fingerprint=NEW.fingerprint FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Expected an original physical object owner'; END IF;
    IF owner_row.worker_write_issuance_event IS NOT NULL THEN
        PERFORM require_original_ordinary_dataset_slot(NEW, owner_row);
    ELSIF num_nonnulls(owner_row.maintenance_issuance_event,owner_row.maintenance_publication_fingerprint)<>1 THEN
        RAISE EXCEPTION 'Expected an original maintenance object owner';
    ELSIF owner_row.maintenance_issuance_event IS NOT NULL THEN
        original:=require_live_maintenance_object_stage(owner_row.maintenance_issuance_event, NEW.fingerprint);
        IF NEW.format_table_uuid IS NOT NULL OR NEW.base_snapshot IS NOT NULL OR NEW.issued_event IS NOT NULL
            OR NEW.control_table_id<>original.table_id OR NEW.catalog_name<>original.catalog_name
            OR NEW.catalog_incarnation<>original.catalog_incarnation_id OR NEW.catalog_revision<>original.catalog_revision
            OR NEW.schema_name<>original.schema_name OR NEW.table_name<>original.table_name
            OR NEW.table_root<>original.format_location OR NEW.storage_scope<>owner_row.maintenance_scope_sha256
            OR NEW.provider<>upper(split_part(NEW.table_root,'://',1))
            OR left(NEW.uri,length(NEW.table_root)+1)<>NEW.table_root||'/'
            OR NEW.object_key<>regexp_replace(NEW.uri,'^[a-z0-9]+://[^/]+/','')
            OR NOT EXISTS (
                SELECT 1 FROM compaction_group_worker_issuances i
                JOIN table_control_maintenance_run r ON r.run_id=i.run_id
                WHERE i.issuance_event_id=owner_row.maintenance_issuance_event
                  AND NEW.execution_id=i.run_id::text AND NEW.tenant_id=r.details->>'maintenance_tenant')
        THEN RAISE EXCEPTION 'Physical slot differs from its original maintenance scope'; END IF;
    ELSE
        publication:=require_live_maintenance_publication_object_owner(owner_row.maintenance_publication_fingerprint,false);
        SELECT table_id INTO run_table FROM table_control_maintenance_run WHERE run_id=publication.execution_id::uuid;
        IF NEW.format_table_uuid IS NOT NULL OR NEW.base_snapshot IS NOT NULL OR NEW.issued_event IS NOT NULL
            OR NEW.control_table_id<>run_table OR NEW.execution_id<>publication.execution_id
            OR NEW.tenant_id<>publication.tenant_id OR NEW.catalog_name<>publication.catalog_name
            OR NEW.catalog_incarnation<>publication.catalog_incarnation OR NEW.catalog_revision<>publication.catalog_revision
            OR NEW.schema_name<>publication.schema_name OR NEW.table_name<>publication.table_name
            OR NEW.table_root<>publication.dataset_uri OR NEW.storage_scope<>publication.exact_revision_scope_sha256
            OR NEW.provider<>upper(split_part(NEW.table_root,'://',1))
            OR NEW.object_key<>regexp_replace(NEW.uri,'^[a-z0-9]+://[^/]+/','')
            OR NEW.uri NOT IN (publication.dataset_uri||'/'||publication.manifest_relative_path,
                publication.dataset_uri||'/_transactions/'||publication.base_version::text||'-'||
                    publication.execution_id||'.txn') OR NEW.bytes NOT BETWEEN 1 AND 8388608
            OR (TG_OP='INSERT' AND publication.state<>'PREPARING') THEN
            RAISE EXCEPTION 'Final metadata slot differs from its original maintenance publication';
        END IF;
    END IF;
    IF TG_OP='INSERT' THEN
        IF NEW.state<>'RESERVED' OR NEW.object_version IS NOT NULL THEN
            RAISE EXCEPTION 'Original maintenance output must be reserved before physical submission';
        END IF;
    ELSIF (to_jsonb(NEW)-ARRAY['state','object_version'])
          IS DISTINCT FROM (to_jsonb(OLD)-ARRAY['state','object_version'])
        OR NOT ((OLD.state='RESERVED' AND NEW.state='STARTED')
            OR (OLD.state='STARTED' AND NEW.state='ACKNOWLEDGED')
            OR (OLD.state='ACKNOWLEDGED' AND NEW.state='VERIFIED' AND NEW.object_version=OLD.object_version))
    THEN RAISE EXCEPTION 'Invalid original maintenance physical slot transition'; END IF;
    RETURN NEW;
END $$;
