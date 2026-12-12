-- Extend the existing physical object ledger, not the logical write journal.
-- No added relations or lifecycle states: an original V249 maintenance attempt owns
-- its physical slots. Legacy format-specific numeric/UUID fields are not fabricated.
ALTER TABLE iceberg_object_owners
    ADD COLUMN maintenance_issuance_event UUID UNIQUE
        REFERENCES compaction_group_worker_issuances(issuance_event_id),
    ADD COLUMN maintenance_scope_sha256 VARCHAR(64),
    DROP CONSTRAINT iceberg_object_owners_check,
    DROP CONSTRAINT iceberg_object_owners_check1,
    ADD CONSTRAINT physical_object_owner_domain CHECK (
        num_nonnulls(write_fingerprint,compaction_fingerprint,maintenance_issuance_event)=1),
    ADD CONSTRAINT physical_object_owner_identity CHECK (
        (maintenance_issuance_event IS NULL AND maintenance_scope_sha256 IS NULL
            AND fingerprint=COALESCE(write_fingerprint,compaction_fingerprint))
        OR (maintenance_issuance_event IS NOT NULL AND maintenance_scope_sha256 IS NOT NULL
            AND maintenance_scope_sha256 ~ '^[0-9a-f]{64}$'));

ALTER TABLE write_commit_reserved_objects
    ALTER COLUMN format_table_uuid DROP NOT NULL,
    ALTER COLUMN base_snapshot DROP NOT NULL,
    ADD CONSTRAINT physical_object_slot_identity_domain CHECK (
        (format_table_uuid IS NULL)=(base_snapshot IS NULL)
        AND (format_table_uuid IS NOT NULL OR issued_event IS NULL));

-- The established Worker issuance, maintenance run, execution owner, source and
-- physical role must all remain current; this function grants no publication.
CREATE FUNCTION require_live_maintenance_object_stage(event UUID, owner_fingerprint VARCHAR)
RETURNS table_control_registry LANGUAGE plpgsql AS $$
DECLARE original table_control_registry%ROWTYPE;
BEGIN
    SELECT z.* INTO original
      FROM compaction_group_worker_issuances i
      JOIN compaction_group_attempts g USING(run_id,page_ordinal,group_ordinal)
      JOIN compaction_pages p USING(run_id,page_ordinal)
      JOIN table_control_maintenance_run r ON r.run_id=i.run_id
      JOIN table_control_registry z ON z.table_id=r.table_id
      JOIN table_control_name_reservation n ON n.table_id=z.table_id
      JOIN catalog_definitions d ON d.name=z.catalog_name
      JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
      JOIN task_state_journal t ON t.event_id=i.issuance_event_id
      JOIN execution_anchor x ON x.execution_id=t.query_id
      JOIN worker_registry w ON w.worker_id=t.worker_id
      WHERE i.issuance_event_id=event AND i.attempt_sha256=owner_fingerprint
        AND g.attempt_id=event AND i.drained_at IS NULL AND g.settled_at IS NULL AND p.settled_at IS NULL
        AND z.state='ACTIVE' AND z.ownership_mode='MANAGED'
        AND z.format=p.page_content#>>'{cursor,plan,table,format}'
        AND z.format_table_uuid=p.page_content#>>'{cursor,plan,table,formatTableUuid}'
        AND z.format_location=p.page_content#>>'{cursor,plan,table,location}'
        AND z.version_token=p.page_content#>>'{cursor,plan,source,token}'
        AND z.catalog_name=n.catalog_name AND z.schema_name=n.schema_name AND z.table_name=n.table_name
        AND d.state='ACTIVE' AND d.incarnation_id=z.catalog_incarnation_id AND d.revision=z.catalog_revision
        AND r.state='RUNNING' AND r.operation IN ('COMPACT','OPTIMIZE')
        AND r.version_before=z.version_token AND r.details->>'compaction_execution'='WORKER'
        AND r.details->>'lease_holder'=l.holder_id AND r.details->>'lease_epoch'=l.epoch::text
        AND g.worker_holder=l.holder_id AND g.worker_epoch=l.epoch
        AND r.details->>'compaction_owner_id'=i.coordinator_id
        AND r.details->>'compaction_owner_incarnation'=i.coordinator_incarnation
        AND r.details->>'compaction_execution_fence'=i.coordinator_fencing_token::text
        AND t.state='SCHEDULED' AND t.report_sequence=0 AND t.recovery_drain_receipt IS NULL
        AND t.query_id=i.run_id::text AND t.task_id=i.task_id AND t.worker_id=i.worker_id
        AND t.coordinator_id=i.coordinator_id AND t.owner_incarnation=i.coordinator_incarnation
        AND t.owner_fencing_token=i.coordinator_fencing_token
        AND encode(sha256(t.admission_seal),'hex')=i.seal_sha256
        AND t.canonical_drain_identity->>'attemptSha256'=i.attempt_sha256
        AND x.owner_id=i.coordinator_id AND x.owner_incarnation=i.coordinator_incarnation
        AND x.fencing_token=i.coordinator_fencing_token AND x.recovery_drain_state<>2
        AND w.host=t.worker_host AND w.http_port=t.worker_http_port
        AND w.admission_domain_id=i.worker_admission_domain AND w.incarnation_id=i.worker_incarnation
      FOR SHARE OF i,g,p,r,z,n,d,l,t,x,w;
    IF NOT FOUND OR NOT EXISTS (
        SELECT 1 FROM compaction_group_worker_issuances i
        JOIN execution_anchor x ON x.execution_id=i.run_id::text
        JOIN table_control_maintenance_run r ON r.run_id=i.run_id
        JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
        WHERE i.issuance_event_id=event AND l.expires_at>clock_timestamp()
          AND x.expires_at>clock_timestamp()
          AND to_timestamp((r.details->>'compaction_deadline_ms')::bigint / 1000.0)>clock_timestamp()
    ) THEN
        RAISE EXCEPTION 'Physical maintenance slots require the exact live original Worker stage';
    END IF;
    RETURN original;
END $$;

CREATE FUNCTION guard_maintenance_object_stage_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.maintenance_issuance_event IS NOT NULL THEN
        PERFORM require_live_maintenance_object_stage(NEW.maintenance_issuance_event, NEW.fingerprint);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER maintenance_object_stage_owner_insert BEFORE INSERT ON iceberg_object_owners
    FOR EACH ROW EXECUTE FUNCTION guard_maintenance_object_stage_owner();

-- Keep every V192/V196/V245 ordinary-write trigger function intact. Only the
-- mutually exclusive original owner domain selects a physical stage transition.
DROP TRIGGER write_reserved_object_register_owner ON write_commit_reserved_objects;
CREATE TRIGGER write_reserved_object_register_owner BEFORE INSERT ON write_commit_reserved_objects
    FOR EACH ROW WHEN (NEW.format_table_uuid IS NOT NULL) EXECUTE FUNCTION register_iceberg_write_object_owner();

DROP TRIGGER write_reserved_object_transition ON write_commit_reserved_objects;
CREATE TRIGGER write_reserved_object_transition_insert BEFORE INSERT ON write_commit_reserved_objects
    FOR EACH ROW WHEN (NEW.format_table_uuid IS NOT NULL) EXECUTE FUNCTION guard_write_reserved_object();
CREATE TRIGGER write_reserved_object_transition_update BEFORE UPDATE ON write_commit_reserved_objects
    FOR EACH ROW WHEN (OLD.format_table_uuid IS NOT NULL) EXECUTE FUNCTION guard_write_reserved_object();
CREATE TRIGGER write_reserved_object_transition_delete BEFORE DELETE ON write_commit_reserved_objects
    FOR EACH ROW EXECUTE FUNCTION guard_write_reserved_object();

CREATE FUNCTION guard_maintenance_object_slot() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE owner_row iceberg_object_owners%ROWTYPE;
        original table_control_registry%ROWTYPE;
BEGIN
    SELECT * INTO owner_row FROM iceberg_object_owners WHERE fingerprint=NEW.fingerprint FOR SHARE;
    IF NOT FOUND OR owner_row.maintenance_issuance_event IS NULL THEN
        RAISE EXCEPTION 'Expected an original maintenance object owner';
    END IF;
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
CREATE TRIGGER maintenance_object_slot_insert BEFORE INSERT ON write_commit_reserved_objects
    FOR EACH ROW WHEN (NEW.format_table_uuid IS NULL) EXECUTE FUNCTION guard_maintenance_object_slot();
CREATE TRIGGER maintenance_object_slot_update BEFORE UPDATE ON write_commit_reserved_objects
    FOR EACH ROW WHEN (OLD.format_table_uuid IS NULL) EXECUTE FUNCTION guard_maintenance_object_slot();

-- Check the actual immutable group inventory once per batch, including any
-- stage metadata object, under the existing owner lock. No per-file counter state.
CREATE FUNCTION require_maintenance_object_inventory_budget() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE original RECORD;
        reserved RECORD;
BEGIN
    FOR original IN
        SELECT DISTINCT s.fingerprint,
            (p.page_content#>>'{cursor,plan,budget,maxOutputFilesPerGroup}')::bigint AS file_limit,
            (p.page_content#>>'{cursor,plan,budget,maxOutputBytesPerGroup}')::numeric AS byte_limit
        FROM inserted_slots s
        JOIN iceberg_object_owners o USING(fingerprint)
        JOIN compaction_group_worker_issuances i ON i.issuance_event_id=o.maintenance_issuance_event
        JOIN compaction_pages p USING(run_id,page_ordinal)
        WHERE s.format_table_uuid IS NULL
    LOOP
        PERFORM 1 FROM iceberg_object_owners WHERE fingerprint=original.fingerprint FOR UPDATE;
        SELECT count(*) AS files,COALESCE(sum(bytes),0) AS bytes INTO reserved
            FROM write_commit_reserved_objects WHERE fingerprint=original.fingerprint;
        IF reserved.files>original.file_limit OR reserved.bytes>original.byte_limit THEN
            RAISE EXCEPTION 'Original maintenance physical inventory exceeds its existing budget';
        END IF;
    END LOOP;
    RETURN NULL;
END $$;
CREATE TRIGGER maintenance_object_inventory_budget AFTER INSERT ON write_commit_reserved_objects
    REFERENCING NEW TABLE AS inserted_slots
    FOR EACH STATEMENT EXECUTE FUNCTION require_maintenance_object_inventory_budget();

-- The original V249 report remains the task result authority. For enrolled
-- physical-maintenance inventories, it must agree with actual verified slots.
-- No additional task state, report identity or drain witness is created.
CREATE FUNCTION require_maintenance_object_stage_report() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE owner_fingerprint VARCHAR(64);
        inventory RECORD;
BEGIN
    IF NEW.compaction_stage_output IS NULL THEN RETURN NEW; END IF;
    SELECT fingerprint INTO owner_fingerprint FROM iceberg_object_owners
        WHERE maintenance_issuance_event::text=NEW.compaction_stage_output->>'issuanceEventId' FOR SHARE;
    IF NOT FOUND THEN RETURN NEW; END IF;
    SELECT count(*) AS files,COALESCE(sum(bytes),0) AS bytes,
           COALESCE(bool_and(state='VERIFIED'),false) AS verified
       INTO inventory FROM write_commit_reserved_objects WHERE fingerprint=owner_fingerprint;
    IF NOT inventory.verified OR inventory.files<>(NEW.compaction_stage_output->>'outputFiles')::bigint
        OR inventory.bytes<>(NEW.compaction_stage_output->>'outputBytes')::numeric THEN
        RAISE EXCEPTION 'Maintenance stage report must agree with its original verified physical outputs';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER maintenance_object_stage_report BEFORE INSERT ON task_state_journal
    FOR EACH ROW EXECUTE FUNCTION require_maintenance_object_stage_report();
