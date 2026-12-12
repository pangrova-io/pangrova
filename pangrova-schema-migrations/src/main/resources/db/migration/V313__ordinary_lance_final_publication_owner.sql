-- The original V191 candidate owns only its final official metadata. Original
-- V311 Worker DATA/TRANSACTION rows remain immutable, never adopted as a new PUT.
-- This creates no relation, state, removal authority or public qualification.
ALTER TABLE managed_source_publications
    DROP CONSTRAINT managed_source_publications_check2,
    ADD CONSTRAINT managed_source_exact_route_shape CHECK (
        exact_revision_scope_sha256 IS NULL OR (
            exact_revision_scope_sha256 ~ '^[0-9a-f]{64}$' AND
            (dataset_uri LIKE 's3://%' OR
             (dataset_uri LIKE 'oss://%' AND base_version=0 AND published_version=1))));

ALTER TABLE iceberg_object_owners
    ADD COLUMN ordinary_publication_fingerprint TEXT UNIQUE REFERENCES managed_source_publications(fingerprint),
    DROP CONSTRAINT physical_object_owner_domain,
    DROP CONSTRAINT physical_object_owner_identity,
    ADD CONSTRAINT physical_object_owner_domain CHECK (
        num_nonnulls(write_fingerprint,compaction_fingerprint,maintenance_issuance_event,
                    maintenance_publication_fingerprint,worker_write_issuance_event,
                    ordinary_publication_fingerprint)=1),
    ADD CONSTRAINT physical_object_owner_identity CHECK (
        (worker_write_issuance_event IS NULL AND maintenance_issuance_event IS NULL
            AND maintenance_publication_fingerprint IS NULL AND ordinary_publication_fingerprint IS NULL
            AND maintenance_scope_sha256 IS NULL AND fingerprint=COALESCE(write_fingerprint,compaction_fingerprint))
        OR (maintenance_issuance_event IS NOT NULL AND maintenance_scope_sha256 IS NOT NULL
            AND maintenance_scope_sha256 ~ '^[0-9a-f]{64}$')
        OR (maintenance_publication_fingerprint IS NOT NULL AND maintenance_scope_sha256 IS NOT NULL
            AND maintenance_scope_sha256 ~ '^[0-9a-f]{64}$' AND fingerprint=maintenance_publication_fingerprint)
        OR (worker_write_issuance_event IS NOT NULL AND maintenance_scope_sha256 IS NULL)
        OR (ordinary_publication_fingerprint IS NOT NULL AND maintenance_scope_sha256 IS NULL
            AND fingerprint=ordinary_publication_fingerprint));

-- Server-owned deterministic official transaction UUID from the original
-- SHA-256 write fingerprint; exactly the Java and Native publication identity.
CREATE FUNCTION ordinary_final_transaction_relative(fingerprint TEXT) RETURNS TEXT
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT '_transactions/0-'||substr(fingerprint,1,8)||'-'||substr(fingerprint,9,4)||
        '-4'||substr(fingerprint,14,3)||'-'||
        to_hex((get_byte(decode(fingerprint,'hex'),8)&63)|128)||substr(fingerprint,19,2)||
        '-'||substr(fingerprint,21,12)||'.txn'
$$;

CREATE FUNCTION require_current_ordinary_final_owner(owner_fingerprint TEXT)
RETURNS managed_source_publications LANGUAGE plpgsql AS $$
DECLARE original managed_source_publications%ROWTYPE;
BEGIN
    SELECT p.* INTO original FROM managed_source_publications p
      JOIN managed_source_exact_closure_intents ci ON ci.fingerprint=p.fingerprint
      JOIN write_commit_journal w ON w.query_id=p.execution_id AND w.commit_fingerprint=p.fingerprint
      JOIN execution_anchor x ON x.execution_id=p.execution_id
      JOIN managed_source_heads h ON h.catalog_name=p.catalog_name AND h.catalog_incarnation=p.catalog_incarnation
          AND h.tenant_id=p.tenant_id AND h.schema_name=p.schema_name AND h.table_name=p.table_name
      JOIN table_control_registry z ON z.catalog_name=p.catalog_name AND z.catalog_incarnation_id=p.catalog_incarnation
          AND z.catalog_revision=p.catalog_revision AND z.schema_name=p.schema_name AND z.table_name=p.table_name
      JOIN table_control_name_reservation n ON n.table_id=z.table_id
      JOIN catalog_definitions d ON d.name=p.catalog_name AND d.incarnation_id=p.catalog_incarnation
          AND d.revision=p.catalog_revision
      WHERE p.fingerprint=owner_fingerprint AND p.state IN ('PREPARING','PREPARED')
        AND p.base_version=0 AND p.published_version=1 AND p.inherited_membership IS NULL
        AND p.dataset_uri LIKE 'oss://%' AND p.exact_receipt_protocol=3
        AND p.manifest_relative_path='_pangrova/prepared/'||p.fingerprint||'.manifest'
        AND ci.base_membership IS NULL AND ci.scope_sha256=p.exact_revision_scope_sha256
        AND h.table_id=p.table_id AND h.dataset_uri=p.dataset_uri AND h.generation=p.generation
        AND h.revision=p.base_revision AND h.visible_version=0 AND h.schema_sha256=p.schema_sha256
        AND z.state='ACTIVE' AND z.ownership_mode='MANAGED' AND z.format='LANCE'
        AND z.format_table_uuid=p.table_id AND z.format_location=p.dataset_uri
        AND n.catalog_name=z.catalog_name AND n.schema_name=z.schema_name AND n.table_name=z.table_name
        AND d.state='ACTIVE' AND d.provider='lance'
        AND w.tenant_id=p.tenant_id AND w.catalog_name=p.catalog_name AND w.table_name=p.schema_name||'.'||p.table_name
        AND w.base_snapshot_id=0 AND w.write_mode='INSERT' AND w.state='PENDING' AND w.publication_started
        AND w.published_version IS NULL AND w.owner_id=p.intent_owner_id
        AND w.owner_incarnation=p.intent_owner_incarnation AND w.execution_fencing_token=p.intent_owner_token
        AND x.expires_at>clock_timestamp() AND x.recovery_drain_state<>2
        AND (x.fencing_token>w.execution_fencing_token OR
            (x.fencing_token=w.execution_fencing_token AND x.owner_id=w.owner_id
                AND x.owner_incarnation=w.owner_incarnation))
        AND EXISTS (
            SELECT 1 FROM iceberg_object_owners o
            JOIN physical_write_issuance_inventory i ON i.event_id=o.worker_write_issuance_event
            JOIN write_commit_reserved_objects data ON data.fingerprint=o.fingerprint
                AND data.ordinary_slot_role='DATA' AND data.state='VERIFIED'
            JOIN write_commit_reserved_objects txn ON txn.fingerprint=o.fingerprint
                AND txn.ordinary_slot_role='TRANSACTION' AND txn.state='VERIFIED'
            WHERE i.query_id=p.execution_id AND o.worker_write_scope_sha256=p.exact_revision_scope_sha256
                AND data.control_table_id=z.table_id AND txn.control_table_id=z.table_id
                AND data.storage_scope=p.exact_revision_scope_sha256 AND txn.storage_scope=data.storage_scope
                AND (i.retired OR EXISTS (
                    SELECT 1 FROM task_state_journal t WHERE t.query_id=i.query_id AND t.task_id=i.task_id
                        AND t.worker_id=i.worker_id AND t.coordinator_id=i.coordinator_id
                        AND t.owner_incarnation=i.owner_incarnation AND t.owner_fencing_token=i.owner_fencing_token
                        AND t.state='FINISHED' AND t.report_sequence>0)))
        FOR SHARE OF p,ci,w,x,h,z,n,d;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Final ordinary metadata requires its original pending publication and terminal slots';
    END IF;
    RETURN original;
END $$;

CREATE FUNCTION guard_ordinary_final_publication_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.ordinary_publication_fingerprint IS NOT NULL THEN
        PERFORM require_current_ordinary_final_owner(NEW.ordinary_publication_fingerprint);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER ordinary_final_publication_owner_insert BEFORE INSERT ON iceberg_object_owners
    FOR EACH ROW EXECUTE FUNCTION guard_ordinary_final_publication_owner();

-- Retain all existing stage, maintenance and live ordinary Worker dispatch branches.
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
    ELSIF owner_row.ordinary_publication_fingerprint IS NOT NULL THEN
        publication:=require_current_ordinary_final_owner(owner_row.ordinary_publication_fingerprint);
        SELECT table_id INTO STRICT run_table FROM table_control_registry
            WHERE catalog_name=publication.catalog_name AND catalog_incarnation_id=publication.catalog_incarnation
              AND catalog_revision=publication.catalog_revision AND schema_name=publication.schema_name
              AND table_name=publication.table_name AND state='ACTIVE' AND format='LANCE'
              AND format_table_uuid=publication.table_id AND format_location=publication.dataset_uri;
        IF NEW.format_table_uuid IS NOT NULL OR NEW.base_snapshot IS NOT NULL OR NEW.issued_event IS NOT NULL
            OR NEW.ordinary_slot_role IS NOT NULL OR NEW.control_table_id<>run_table
            OR NEW.execution_id<>publication.execution_id OR NEW.tenant_id<>publication.tenant_id
            OR NEW.catalog_name<>publication.catalog_name OR NEW.catalog_incarnation<>publication.catalog_incarnation
            OR NEW.catalog_revision<>publication.catalog_revision OR NEW.schema_name<>publication.schema_name
            OR NEW.table_name<>publication.table_name OR NEW.table_root<>publication.dataset_uri
            OR NEW.storage_scope<>publication.exact_revision_scope_sha256 OR NEW.provider<>'OSS'
            OR NEW.object_key<>regexp_replace(NEW.uri,'^oss://[^/]+/','')
            OR NEW.uri NOT IN (publication.dataset_uri||'/'||publication.manifest_relative_path,
                publication.dataset_uri||'/'||ordinary_final_transaction_relative(publication.fingerprint))
            OR NEW.bytes NOT BETWEEN 1 AND 8388608
            OR (TG_OP='INSERT' AND publication.state<>'PREPARING')
        THEN RAISE EXCEPTION 'Final ordinary metadata differs from its original publication'; END IF;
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
