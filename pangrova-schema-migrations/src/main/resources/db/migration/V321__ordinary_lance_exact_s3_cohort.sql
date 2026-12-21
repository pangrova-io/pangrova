-- Private exact ordinary S3 cohort: retain the original V156 issued task, V192
-- actual provider version/independent verification, V245 owner, V194 joined SDK
-- response and V191 immutable acceptance. Existing ordinary OSS, S3 legacy,
-- state transitions, historical rows and default/public qualification are unchanged.
-- No table, lifecycle, receipt type, or historical backfill is introduced.

CREATE OR REPLACE FUNCTION ordinary_transaction_extent_valid(allocation jsonb) RETURNS boolean
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE extent jsonb; prefix TEXT; maximum TEXT; data_uri TEXT; marker TEXT; root TEXT; relative TEXT; member RECORD;
BEGIN
    IF NOT (allocation ? 'ordinaryTransaction') THEN RETURN true; END IF;
    extent:=allocation->'ordinaryTransaction';
    IF allocation->>'provider' IS DISTINCT FROM 'lance'
        OR jsonb_typeof(extent) IS DISTINCT FROM 'object'
        OR NOT (extent ?& ARRAY['prefix','maximumBytes'])
        OR extent-ARRAY['prefix','maximumBytes']<>'{}'::jsonb
        OR jsonb_typeof(extent->'prefix') IS DISTINCT FROM 'string'
        OR jsonb_typeof(extent->'maximumBytes') IS DISTINCT FROM 'number'
    THEN RETURN false; END IF;
    prefix:=extent->>'prefix';
    maximum:=extent->>'maximumBytes';
    data_uri:=allocation->>'objectLocation';
    IF octet_length(prefix) NOT BETWEEN 1 AND 8192
        OR maximum!~'^[0-9]{1,7}$'
        OR maximum::BIGINT NOT BETWEEN 1 AND 1048576
        OR data_uri!~'^(s3|oss)://[^/]+/.+/data/attempt-[0-9a-f]{64}[.]lance$'
    THEN RETURN false; END IF;
    marker:=regexp_replace(data_uri,'^.*/data/(attempt-[0-9a-f]{64})[.]lance$','\1');
    root:=regexp_replace(data_uri,'/data/attempt-[0-9a-f]{64}[.]lance$','');
    IF allocation ? 'outputLocations' THEN
        IF NOT physical_write_output_locations_valid(allocation) THEN RETURN false; END IF;
        FOR member IN SELECT value,ordinality FROM jsonb_array_elements_text(allocation->'outputLocations')
                WITH ORDINALITY
        LOOP
            IF member.ordinality>1 AND member.value IS DISTINCT FROM root||'/data/'||marker||'-'||
                    lpad((member.ordinality-1)::text,3,'0')||'.lance' THEN RETURN false; END IF;
        END LOOP;
    END IF;
    IF left(prefix,length(root)+1) IS DISTINCT FROM root||'/' THEN RETURN false; END IF;
    relative:=substring(prefix FROM length(root)+2);
    RETURN relative~'^(?:[a-zA-Z0-9._=-]+/)+attempt-[0-9a-f]{64}$'
        AND relative!~'(^|/)[.]{1,2}(/|$)' AND right(prefix,length(marker)+1)='/'||marker;
END $$;

CREATE OR REPLACE FUNCTION require_live_ordinary_dataset_owner(o iceberg_object_owners)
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
          AND (NOT (t.physical_write_allocation ? 'outputLocations')
              OR ((t.physical_write_allocation ? 'ordinaryTransaction')
                  AND ordinary_transaction_extent_valid(t.physical_write_allocation)
                  AND physical_write_output_locations_valid(t.physical_write_allocation)))
          AND t.physical_write_allocation->>'baseSnapshotId'=h.visible_version::text
          AND encode(sha256(h.payload),'hex')=(o).worker_write_source_sha256
          AND d.state='ACTIVE' AND d.provider='lance'
          AND (d.allowed_tenants IS NULL OR d.allowed_tenants='[]'::jsonb OR d.allowed_tenants ? h.tenant_id)
          AND z.state='ACTIVE' AND z.ownership_mode='MANAGED' AND z.format='LANCE'
          AND z.catalog_incarnation_id=d.incarnation_id AND z.catalog_revision=d.revision
          AND (h.dataset_uri LIKE 'oss://%'
              OR (h.dataset_uri LIKE 's3://%' AND t.physical_write_allocation ? 'ordinaryTransaction'
                  AND ordinary_transaction_extent_valid(t.physical_write_allocation)))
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

CREATE OR REPLACE FUNCTION require_original_ordinary_dataset_slot(s write_commit_reserved_objects,o iceberg_object_owners)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE original RECORD; allocation jsonb; extent jsonb;
BEGIN
    SELECT * INTO STRICT original FROM require_live_ordinary_dataset_owner(o);
    SELECT t.physical_write_allocation INTO STRICT allocation FROM task_state_journal t
        WHERE t.event_id=(o).worker_write_issuance_event FOR SHARE;
    extent:=allocation->'ordinaryTransaction';
    IF (s).format_table_uuid IS NOT NULL OR (s).base_snapshot IS NOT NULL OR (s).issued_event IS NOT NULL
        OR (s).execution_id IS DISTINCT FROM original.execution OR (s).tenant_id IS DISTINCT FROM original.tenant
        OR (s).catalog_name IS DISTINCT FROM original.catalog OR (s).catalog_incarnation IS DISTINCT FROM original.incarnation
        OR (s).catalog_revision IS DISTINCT FROM original.revision
        OR (s).schema_name IS DISTINCT FROM original.schema_name OR (s).table_name IS DISTINCT FROM original.table_name
        OR (s).control_table_id IS DISTINCT FROM original.control_table
        OR (s).table_root IS DISTINCT FROM original.root
        OR (s).storage_scope IS DISTINCT FROM (o).worker_write_scope_sha256 OR (s).provider IS DISTINCT FROM upper(split_part(original.root,'://',1))
        OR (s).object_key IS DISTINCT FROM regexp_replace((s).uri,'^(s3|oss)://[^/]+/','')
    THEN RAISE EXCEPTION 'Ordinary slot differs from its original managed owner'; END IF;

    -- Existing data-only issuance history never gains a transaction slot.
    IF (s).ordinary_slot_role='DATA' OR ((s).ordinary_slot_role IS NULL AND extent IS NULL) THEN
        IF (s).uri IS DISTINCT FROM ordinary_issued_data_uri(allocation,COALESCE((s).ordinary_data_ordinal,0))
            OR (s).bytes NOT BETWEEN 1 AND (o).worker_write_file_bytes
            OR (COALESCE((s).ordinary_data_ordinal,0)>0 AND NOT EXISTS (
                SELECT 1 FROM write_commit_reserved_objects predecessor
                WHERE predecessor.fingerprint=(s).fingerprint AND predecessor.ordinary_slot_role='DATA'
                  AND COALESCE(predecessor.ordinary_data_ordinal,0)=COALESCE((s).ordinary_data_ordinal,0)-1
                  AND predecessor.state='VERIFIED'))
            OR (EXISTS (SELECT 1 FROM write_commit_reserved_objects txn
                WHERE txn.fingerprint=(s).fingerprint AND txn.ordinary_slot_role='TRANSACTION')
                AND NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects existing
                    WHERE existing.reservation=(s).reservation AND existing.fingerprint=(s).fingerprint))
        THEN RAISE EXCEPTION 'Ordinary data slot differs from its original bounded verified prefix'; END IF;
    ELSIF (s).ordinary_slot_role IN ('TRANSACTION','EMPTY_TRANSACTION') THEN
        IF extent IS NULL OR NOT ordinary_transaction_extent_valid(allocation)
            OR (s).uri IS DISTINCT FROM (extent->>'prefix')||'/transaction-'||encode((s).sha256,'hex')||'.pb'
            OR (s).bytes NOT BETWEEN 1 AND (extent->>'maximumBytes')::BIGINT
            OR ((s).ordinary_slot_role='TRANSACTION' AND (NOT EXISTS (
                SELECT 1 FROM write_commit_reserved_objects data
                WHERE data.fingerprint=(s).fingerprint AND data.ordinary_slot_role='DATA'
                  AND COALESCE(data.ordinary_data_ordinal,0)=0
                  AND data.uri=original.uri AND data.state='VERIFIED')
                OR EXISTS (SELECT 1 FROM write_commit_reserved_objects data
                    WHERE data.fingerprint=(s).fingerprint AND data.ordinary_slot_role='DATA'
                        AND data.state<>'VERIFIED')))
            OR ((s).ordinary_slot_role='EMPTY_TRANSACTION' AND EXISTS (
                SELECT 1 FROM write_commit_reserved_objects nonempty
                WHERE nonempty.fingerprint=(s).fingerprint
                  AND nonempty.ordinary_slot_role IN ('DATA','TRANSACTION')))
        THEN RAISE EXCEPTION 'Ordinary transaction requires its original exact bounded file cohort'; END IF;
    ELSE RAISE EXCEPTION 'Original ordinary role is missing';
    END IF;
END $$;

CREATE OR REPLACE FUNCTION require_current_ordinary_final_owner(owner_fingerprint TEXT)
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
        AND p.published_version=p.base_version+1
        AND ((p.base_version=0 AND p.inherited_membership IS NULL)
            OR (p.base_version>0 AND EXISTS (
                SELECT 1 FROM managed_source_publications b
                JOIN managed_source_exact_closure_seals bs ON bs.fingerprint=b.fingerprint
                JOIN iceberg_object_owners bo ON bo.ordinary_publication_fingerprint=b.fingerprint
                    AND bo.fingerprint=b.fingerprint
                WHERE b.fingerprint=p.inherited_membership AND b.state='ACCEPTED'
                  AND b.published_version=p.base_version AND b.published_version=b.base_version+1
                  AND b.catalog_name=p.catalog_name AND b.catalog_incarnation=p.catalog_incarnation
                  AND b.catalog_revision=p.catalog_revision AND b.tenant_id=p.tenant_id
                  AND b.table_id=p.table_id AND b.dataset_uri=p.dataset_uri AND b.generation=p.generation
                  AND b.schema_sha256=p.schema_sha256 AND b.exact_receipt_protocol=3
                  AND b.exact_revision_scope_sha256=p.exact_revision_scope_sha256
            )))
        AND (p.dataset_uri LIKE 'oss://%' OR p.dataset_uri LIKE 's3://%') AND p.exact_receipt_protocol=3
        AND p.manifest_relative_path='_pangrova/prepared/'||p.fingerprint||'.manifest'
        AND ci.base_membership IS NOT DISTINCT FROM p.inherited_membership AND ci.scope_sha256=p.exact_revision_scope_sha256
        AND h.table_id=p.table_id AND h.dataset_uri=p.dataset_uri AND h.generation=p.generation
        AND h.revision=p.base_revision AND h.visible_version=p.base_version AND h.schema_sha256=p.schema_sha256
        AND z.state='ACTIVE' AND z.ownership_mode='MANAGED' AND z.format='LANCE'
        AND z.format_table_uuid=p.table_id AND z.format_location=p.dataset_uri
        AND n.catalog_name=z.catalog_name AND n.schema_name=z.schema_name AND n.table_name=z.table_name
        AND d.state='ACTIVE' AND d.provider='lance'
        AND w.tenant_id=p.tenant_id AND w.catalog_name=p.catalog_name AND w.table_name=p.schema_name||'.'||p.table_name
        AND w.base_snapshot_id=p.base_version AND w.write_mode='INSERT' AND w.state='PENDING' AND w.publication_started
        AND w.published_version IS NULL AND w.owner_id=p.intent_owner_id
        AND w.owner_incarnation=p.intent_owner_incarnation AND w.execution_fencing_token=p.intent_owner_token
        AND x.expires_at>clock_timestamp() AND x.recovery_drain_state<>2
        AND (x.fencing_token>w.execution_fencing_token OR
            (x.fencing_token=w.execution_fencing_token AND x.owner_id=w.owner_id
                AND x.owner_incarnation=w.owner_incarnation))
        AND EXISTS (
            SELECT 1 FROM iceberg_object_owners o
            JOIN physical_write_issuance_inventory i ON i.event_id=o.worker_write_issuance_event
            JOIN write_commit_reserved_objects txn ON txn.fingerprint=o.fingerprint
                AND txn.ordinary_slot_role IN ('TRANSACTION','EMPTY_TRANSACTION') AND txn.state='VERIFIED'
            LEFT JOIN write_commit_reserved_objects data ON data.fingerprint=o.fingerprint
                AND data.ordinary_slot_role='DATA'
            WHERE i.query_id=p.execution_id
                AND (p.dataset_uri LIKE 'oss://%' OR (i.physical_write_allocation ? 'ordinaryTransaction'
                    AND ordinary_transaction_extent_valid(i.physical_write_allocation)))
                AND txn.provider=upper(split_part(p.dataset_uri,'://',1))
                AND (i.physical_write_allocation->>'baseSnapshotId')=p.base_version::text
                AND o.worker_write_scope_sha256=p.exact_revision_scope_sha256
                AND txn.control_table_id=z.table_id AND txn.storage_scope=p.exact_revision_scope_sha256
                AND ((txn.ordinary_slot_role='TRANSACTION' AND data.state='VERIFIED'
                      AND data.control_table_id=z.table_id AND data.storage_scope=txn.storage_scope
                      AND data.provider=txn.provider
                      AND NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects bad
                          WHERE bad.fingerprint=o.fingerprint AND bad.ordinary_slot_role='DATA'
                            AND (bad.state<>'VERIFIED' OR bad.control_table_id<>z.table_id
                              OR bad.storage_scope<>txn.storage_scope OR bad.provider<>txn.provider)))
                     OR (txn.ordinary_slot_role='EMPTY_TRANSACTION' AND data.fingerprint IS NULL))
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

CREATE OR REPLACE FUNCTION guard_managed_object_slot() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE owner_row iceberg_object_owners%ROWTYPE;
        original table_control_registry%ROWTYPE;
        publication managed_source_publications%ROWTYPE;
        run_table uuid;
BEGIN
    SELECT * INTO owner_row FROM iceberg_object_owners WHERE fingerprint=NEW.fingerprint FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Expected an original physical object owner'; END IF;
    -- The actual already joined provider call can return after its original lease.
    -- This sole receipt transition retains the original version; it cannot start,
    -- verify, publish, or change any allocation field.
    IF TG_OP='UPDATE' AND OLD.state='STARTED' AND NEW.state='ACKNOWLEDGED'
        AND OLD.object_version IS NULL AND NEW.object_version IS NOT NULL
        AND num_nonnulls(owner_row.worker_write_issuance_event,owner_row.ordinary_publication_fingerprint)=1
    THEN
        IF (to_jsonb(NEW)-ARRAY['state','object_version'])
            IS DISTINCT FROM (to_jsonb(OLD)-ARRAY['state','object_version'])
        THEN RAISE EXCEPTION 'Original late acknowledgement cannot change its physical allocation'; END IF;
        IF owner_row.worker_write_issuance_event IS NOT NULL THEN
            IF NEW.ordinary_slot_role IS NULL OR NOT EXISTS (
                SELECT 1 FROM physical_write_issuance_inventory i
                WHERE i.event_id=owner_row.worker_write_issuance_event
                  AND encode(sha256(i.admission_seal),'hex')=owner_row.fingerprint
                  AND i.query_id=NEW.execution_id
                  AND i.physical_write_allocation->>'tenantId'=NEW.tenant_id
                  AND i.physical_write_allocation->>'catalogName'=NEW.catalog_name
                  AND i.physical_write_allocation->>'catalogIncarnation'=NEW.catalog_incarnation
                  AND (i.physical_write_allocation->>'catalogRevision')::BIGINT=NEW.catalog_revision
                  AND i.physical_write_allocation->>'targetTable'=NEW.catalog_name||'.'||NEW.schema_name||'.'||NEW.table_name
                  AND i.physical_write_allocation->>'provider'='lance'
                  AND NEW.storage_scope=owner_row.worker_write_scope_sha256
                  AND NEW.provider=upper(split_part(NEW.table_root,'://',1))
                  AND (NEW.table_root LIKE 'oss://%' OR (NEW.table_root LIKE 's3://%'
                      AND i.physical_write_allocation ? 'ordinaryTransaction'
                      AND ordinary_transaction_extent_valid(i.physical_write_allocation)))
                  AND ((NEW.ordinary_slot_role='DATA'
                    AND NEW.uri=ordinary_issued_data_uri(i.physical_write_allocation,
                        COALESCE(NEW.ordinary_data_ordinal,0)))
                    OR (NEW.ordinary_slot_role IN ('TRANSACTION','EMPTY_TRANSACTION')
                      AND NEW.uri=(i.physical_write_allocation->'ordinaryTransaction'->>'prefix')||
                        '/transaction-'||encode(NEW.sha256,'hex')||'.pb'))
            ) THEN RAISE EXCEPTION 'Late acknowledgement lacks its retained original ordinary task'; END IF;
        ELSE
            IF NOT EXISTS (
                SELECT 1 FROM managed_source_publications p
                JOIN managed_source_exact_closure_intents ci ON ci.fingerprint=p.fingerprint
                JOIN managed_source_prepare_invocations i ON i.fingerprint=p.fingerprint
                WHERE p.fingerprint=owner_row.ordinary_publication_fingerprint
                  AND p.execution_id=NEW.execution_id AND i.execution_id=p.execution_id AND i.state='DRAINED'
                  AND i.response_sha256 IS NOT NULL
                  AND p.tenant_id=NEW.tenant_id AND p.catalog_name=NEW.catalog_name
                  AND p.catalog_incarnation=NEW.catalog_incarnation AND p.catalog_revision=NEW.catalog_revision
                  AND p.schema_name=NEW.schema_name AND p.table_name=NEW.table_name
                  AND p.dataset_uri=NEW.table_root AND p.exact_revision_scope_sha256=NEW.storage_scope
                  AND ci.scope_sha256=NEW.storage_scope AND NEW.provider=upper(split_part(p.dataset_uri,'://',1))
                  AND (p.dataset_uri LIKE 'oss://%' OR p.dataset_uri LIKE 's3://%')
                  AND NEW.uri IN (p.dataset_uri||'/'||p.manifest_relative_path,
                      p.dataset_uri||'/'||ordinary_final_transaction_relative(p.fingerprint))
            ) THEN RAISE EXCEPTION 'Late acknowledgement lacks its retained original publication'; END IF;
        END IF;
        RETURN NEW;
    END IF;
    IF owner_row.index_publication_fingerprint IS NOT NULL THEN
        PERFORM require_original_lance_index_slot(NEW,owner_row,TG_OP='INSERT');
    ELSIF owner_row.worker_write_issuance_event IS NOT NULL THEN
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
            OR NEW.storage_scope<>publication.exact_revision_scope_sha256
            OR NEW.provider IS DISTINCT FROM upper(split_part(publication.dataset_uri,'://',1))
            OR NEW.object_key<>regexp_replace(NEW.uri,'^(s3|oss)://[^/]+/','')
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
