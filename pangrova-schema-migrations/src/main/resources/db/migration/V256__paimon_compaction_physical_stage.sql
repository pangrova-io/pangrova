-- Exact attempt-owned SDK output, separate from ordinary APPEND and subsequent publication.
-- Reuse V183 never-reused namespace and verified object transitions.
CREATE TABLE paimon_compaction_stage_executions (
    issuance_event UUID PRIMARY KEY REFERENCES compaction_group_worker_issuances(issuance_event_id),
    fingerprint VARCHAR(64) NOT NULL REFERENCES paimon_compaction_admissions(fingerprint),
    started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    sealed_at TIMESTAMPTZ,
    receipt_reference TEXT CHECK(octet_length(receipt_reference) BETWEEN 1 AND 65536),
    output_inventory_sha256 VARCHAR(64) CHECK(output_inventory_sha256 ~ '^[0-9a-f]{64}$'),
    output_membership_sha256 VARCHAR(64) CHECK(output_membership_sha256 ~ '^[0-9a-f]{64}$'),
    output_object_count INT CHECK(output_object_count BETWEEN 0 AND 32768),
    output_file_count INT CHECK(output_file_count BETWEEN 0 AND output_object_count),
    output_bytes BIGINT CHECK(output_bytes>=0),
    CHECK ((sealed_at IS NULL AND receipt_reference IS NULL AND output_inventory_sha256 IS NULL
            AND output_membership_sha256 IS NULL AND output_object_count IS NULL
            AND output_file_count IS NULL AND output_bytes IS NULL)
        OR (sealed_at IS NOT NULL AND sealed_at>=started_at AND receipt_reference IS NOT NULL
            AND output_inventory_sha256 IS NOT NULL AND output_membership_sha256 IS NOT NULL
            AND output_object_count IS NOT NULL AND output_file_count IS NOT NULL AND output_bytes IS NOT NULL))
);
ALTER TABLE paimon_reserved_append_objects
    ADD COLUMN compaction_issuance_event UUID REFERENCES paimon_compaction_stage_executions(issuance_event),
    ADD CHECK(compaction_issuance_event IS NULL OR issued_event IS NULL);
CREATE INDEX paimon_compaction_reserved_objects ON paimon_reserved_append_objects(compaction_issuance_event)
    WHERE compaction_issuance_event IS NOT NULL;

-- Fence each mutation by the original live maintenance and physical Worker relationship,
-- exact serving parent and current execution ownership. This is not a drain witness.
CREATE FUNCTION require_live_paimon_compaction_stage(event UUID, owner_fingerprint VARCHAR)
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM paimon_compaction_admissions a
      JOIN paimon_catalog_owners o ON o.fingerprint=a.fingerprint AND o.compaction_fingerprint=a.fingerprint
      JOIN paimon_catalog_publications parent ON parent.fingerprint=a.parent_fingerprint
      JOIN paimon_catalog_heads h ON h.table_uuid=parent.table_uuid AND h.branch=parent.branch
      JOIN table_control_maintenance_run r ON r.run_id=a.run_id
      JOIN table_control_registry z ON z.table_id=r.table_id
      JOIN table_control_name_reservation n ON n.table_id=z.table_id
      JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
      JOIN compaction_group_worker_issuances i ON i.run_id=r.run_id
      JOIN compaction_group_attempts g ON (g.run_id,g.page_ordinal,g.group_ordinal)=(i.run_id,i.page_ordinal,i.group_ordinal)
      JOIN compaction_pages p ON (p.run_id,p.page_ordinal)=(i.run_id,i.page_ordinal)
      JOIN task_state_journal t ON t.event_id=i.issuance_event_id
      JOIN execution_anchor x ON x.execution_id=t.query_id
      JOIN worker_registry w ON w.worker_id=t.worker_id
      WHERE a.fingerprint=owner_fingerprint AND i.issuance_event_id=event
        AND g.attempt_id=event AND i.drained_at IS NULL AND g.settled_at IS NULL AND p.settled_at IS NULL
        AND h.reference_revision=parent.reference_revision AND h.snapshot_id=parent.snapshot_id
        AND z.catalog_name=h.catalog_name AND z.schema_name=h.schema_name AND z.table_name=h.table_name
        AND z.catalog_incarnation_id=h.catalog_incarnation AND z.catalog_revision=h.catalog_revision
        AND z.state='ACTIVE' AND z.ownership_mode='MANAGED' AND z.format='PAIMON'
        AND z.format_table_uuid=h.table_uuid::text AND z.format_location=h.table_root
        AND n.catalog_name=h.catalog_name AND n.schema_name=h.schema_name AND n.table_name=h.table_name
        AND r.state='RUNNING' AND r.operation='COMPACT' AND r.version_before=a.version_before
        AND r.actor=a.actor AND r.details->>'maintenance_tenant'=h.tenant_id
        AND r.details->>'lease_holder'=a.lease_holder AND r.details->>'lease_epoch'=a.lease_epoch::text
        AND l.holder_id=a.lease_holder AND l.epoch=a.lease_epoch AND l.expires_at>clock_timestamp()
        AND t.state='SCHEDULED' AND t.report_sequence=0 AND t.recovery_drain_receipt IS NULL
        AND t.query_id=i.run_id::text AND t.task_id=i.task_id AND t.worker_id=i.worker_id
        AND t.coordinator_id=i.coordinator_id AND t.owner_incarnation=i.coordinator_incarnation
        AND t.owner_fencing_token=i.coordinator_fencing_token
        AND encode(sha256(t.admission_seal),'hex')=i.seal_sha256
        AND t.canonical_drain_identity->>'attemptSha256'=i.attempt_sha256
        AND x.owner_id=i.coordinator_id AND x.owner_incarnation=i.coordinator_incarnation
        AND x.fencing_token=i.coordinator_fencing_token AND x.expires_at>clock_timestamp()
        AND x.recovery_drain_state<>2
        AND w.host=t.worker_host AND w.http_port=t.worker_http_port
        AND w.admission_domain_id=i.worker_admission_domain AND w.incarnation_id=i.worker_incarnation
      FOR SHARE OF h,z,n,r,l,i,g,p,t,x,w;
    IF NOT FOUND OR NOT EXISTS (
        SELECT 1 FROM compaction_group_worker_issuances i
          JOIN execution_anchor x ON x.execution_id=i.run_id::text
          JOIN table_control_maintenance_run r ON r.run_id=i.run_id
          JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
        WHERE i.issuance_event_id=event AND x.expires_at>clock_timestamp() AND l.expires_at>clock_timestamp()
    ) THEN
        RAISE EXCEPTION 'Paimon physical stage requires its exact current original Worker and maintenance owner';
    END IF;
END $$;

CREATE FUNCTION guard_paimon_compaction_stage_execution() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    objects BIGINT;
    total NUMERIC;
    identity_bytes NUMERIC;
    framed BYTEA;
    root_uri TEXT;
    scope TEXT;
    domain BYTEA:=convert_to('pangrova-catalog-object-members-v1','UTF8');
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'Original Paimon physical stage is immutable';
    END IF;
    PERFORM require_live_paimon_compaction_stage(NEW.issuance_event,NEW.fingerprint);
    IF TG_OP='INSERT' THEN
        IF NEW.sealed_at IS NOT NULL THEN
            RAISE EXCEPTION 'Paimon physical stage starts before any SDK submission';
        END IF;
        RETURN NEW;
    END IF;
    IF OLD.sealed_at IS NOT NULL OR NEW.sealed_at IS NULL
        OR (NEW.issuance_event,NEW.fingerprint,NEW.started_at)
            IS DISTINCT FROM (OLD.issuance_event,OLD.fingerprint,OLD.started_at) THEN
        RAISE EXCEPTION 'Original Paimon physical stage and first output seal are immutable';
    END IF;
    SELECT count(*),COALESCE(sum(bytes),0),
        COALESCE(sum(octet_length(uri)+octet_length(object_version)+octet_length(object_key)+128),0)
        INTO objects,total,identity_bytes FROM paimon_reserved_append_objects
        WHERE compaction_issuance_event=OLD.issuance_event;
    IF objects<>NEW.output_object_count OR total<>NEW.output_bytes OR identity_bytes>16777216
        OR NEW.output_inventory_sha256<>encode(sha256(convert_to(NEW.receipt_reference,'UTF8')),'hex')
        OR EXISTS (SELECT 1 FROM paimon_reserved_append_objects
            WHERE compaction_issuance_event=OLD.issuance_event AND state<>'VERIFIED') THEN
        RAISE EXCEPTION 'Paimon stage seal requires every exact verified original reserved output';
    END IF;
    SELECT h.table_root,h.storage_namespace INTO root_uri,scope
      FROM paimon_compaction_admissions a JOIN paimon_catalog_publications p ON p.fingerprint=a.parent_fingerprint
      JOIN paimon_catalog_heads h ON h.table_uuid=p.table_uuid AND h.branch=p.branch
      WHERE a.fingerprint=OLD.fingerprint;
    SELECT COALESCE(string_agg(
        int4send(octet_length(uri))||convert_to(uri,'UTF8')
        ||int4send(octet_length(object_version))||convert_to(object_version,'UTF8')
        ||int8send(bytes)||sha256,''::bytea ORDER BY convert_to(uri,'UTF8')), ''::bytea)
       INTO framed FROM paimon_reserved_append_objects WHERE compaction_issuance_event=OLD.issuance_event;
    IF NEW.output_membership_sha256<>encode(sha256(
        int4send(octet_length(domain))||domain
        ||int4send(octet_length(scope))||convert_to(scope,'UTF8')
        ||int4send(octet_length(root_uri))||convert_to(root_uri,'UTF8')||framed),'hex') THEN
        RAISE EXCEPTION 'Paimon output seal differs from its exact ordered provider membership';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER paimon_compaction_stage_immutable BEFORE INSERT OR UPDATE OR DELETE
    ON paimon_compaction_stage_executions FOR EACH ROW EXECUTE FUNCTION guard_paimon_compaction_stage_execution();
CREATE TRIGGER paimon_compaction_stage_no_truncate BEFORE TRUNCATE ON paimon_compaction_stage_executions
    FOR EACH STATEMENT EXECUTE FUNCTION reject_write_commit_journal_truncate();

-- Keep ordinary owner admission exactly as before. Only the compaction branch has
-- the independently started, live and unsealed original Worker execution.
DROP TRIGGER paimon_reserved_object_register_owner ON paimon_reserved_append_objects;
CREATE FUNCTION guard_paimon_reserved_stage_owner() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    byte_limit BIGINT;
    object_count BIGINT;
    reserved_bytes NUMERIC;
BEGIN
    IF TG_OP='UPDATE' AND NEW.compaction_issuance_event IS DISTINCT FROM OLD.compaction_issuance_event THEN
        RAISE EXCEPTION 'Paimon reservation cannot change original stage ownership';
    END IF;
    IF NEW.compaction_issuance_event IS NULL THEN
        IF TG_OP='INSERT' THEN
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
        END IF;
        RETURN NEW;
    END IF;
    PERFORM require_live_paimon_compaction_stage(NEW.compaction_issuance_event,NEW.fingerprint);
    PERFORM 1 FROM paimon_compaction_stage_executions s
        JOIN paimon_compaction_admissions a ON a.fingerprint=s.fingerprint
        JOIN paimon_catalog_publications parent ON parent.fingerprint=a.parent_fingerprint
        JOIN paimon_catalog_heads h ON h.table_uuid=parent.table_uuid AND h.branch=parent.branch
        WHERE s.issuance_event=NEW.compaction_issuance_event AND s.fingerprint=NEW.fingerprint
          AND s.sealed_at IS NULL AND NEW.issued_event IS NULL
          AND (NEW.table_uuid,NEW.branch,NEW.parent_revision,NEW.parent_snapshot,NEW.storage_scope)
            =(parent.table_uuid,parent.branch,parent.reference_revision,parent.snapshot_id,h.storage_namespace)
          AND left(NEW.uri,length(h.table_root)+1)=h.table_root||'/'
        FOR UPDATE OF s;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Paimon reservation requires its unsealed original stage and exact source';
    END IF;
    IF TG_OP='INSERT' THEN
        IF EXISTS(SELECT 1 FROM paimon_catalog_members m WHERE md5(m.uri)=md5(NEW.uri) AND m.uri=NEW.uri) THEN
            RAISE EXCEPTION 'Paimon stage object name was already retained';
        END IF;
        SELECT (p.page_content->'cursor'->'plan'->'budget'->>'maxOutputBytesPerGroup')::bigint
          INTO byte_limit FROM compaction_group_worker_issuances i JOIN compaction_pages p
          ON (p.run_id,p.page_ordinal)=(i.run_id,i.page_ordinal) WHERE i.issuance_event_id=NEW.compaction_issuance_event;
        SELECT count(*),COALESCE(sum(bytes),0) INTO object_count,reserved_bytes FROM paimon_reserved_append_objects
          WHERE compaction_issuance_event=NEW.compaction_issuance_event;
        IF byte_limit IS NULL OR object_count>=32768 OR reserved_bytes+NEW.bytes>byte_limit THEN
            RAISE EXCEPTION 'Paimon physical stage exceeds its original bounded output allocation';
        END IF;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER paimon_reserved_object_register_owner BEFORE INSERT OR UPDATE
    ON paimon_reserved_append_objects FOR EACH ROW EXECUTE FUNCTION guard_paimon_reserved_stage_owner();

-- Physical output settlement must agree with this original immutable SDK/provider seal;
-- the independent V249/V254 drain and task output checks still remain mandatory.
CREATE FUNCTION require_paimon_compaction_physical_output() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.settled_at IS NOT NULL AND EXISTS(SELECT 1 FROM paimon_compaction_admissions a WHERE a.run_id=NEW.run_id)
        AND NOT EXISTS (
            SELECT 1 FROM paimon_compaction_stage_executions s
              JOIN paimon_compaction_admissions a ON a.fingerprint=s.fingerprint
            WHERE a.run_id=NEW.run_id AND s.issuance_event=NEW.attempt_id AND s.sealed_at IS NOT NULL
              AND (s.receipt_reference,s.output_inventory_sha256,s.output_file_count,s.output_bytes)
                =(NEW.receipt_reference,NEW.output_inventory_sha256::text,NEW.output_file_count,NEW.output_bytes)
        ) THEN
        RAISE EXCEPTION 'Paimon compact settlement requires its original physical SDK/provider seal';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER paimon_compaction_physical_group BEFORE UPDATE OF settled_at
    ON compaction_group_attempts FOR EACH ROW EXECUTE FUNCTION require_paimon_compaction_physical_output();
