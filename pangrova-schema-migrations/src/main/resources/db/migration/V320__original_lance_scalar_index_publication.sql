-- Keep the original mutation intent, V194 invocation, V191 closure, V245 owner
-- registry and V192 physical receipt state machine. The first official BTree
-- cohort is an exact accepted S3 source; no new public route or lifecycle.
ALTER TABLE managed_source_mutation_intents
    DROP CONSTRAINT managed_source_mutation_change_shape,
    ADD CONSTRAINT managed_source_mutation_change_shape CHECK(
        (operation='RENAME_COLUMN' AND target_schema_sha256<>base_schema_sha256
            AND field_id IS NOT NULL AND source_name IS NOT NULL
            AND target_name IS NOT NULL AND target_name<>source_name
            AND selected_row_ids IS NULL AND target_row_count IS NULL
            AND field_arrow_schema IS NULL AND field_allocation_id IS NULL)
        OR (operation='DROP_COLUMN' AND target_schema_sha256<>base_schema_sha256
            AND field_id IS NOT NULL AND source_name IS NOT NULL AND lower(source_name)<>'_pangrova_logical_row_id'
            AND target_name IS NULL AND selected_row_ids IS NULL AND target_row_count IS NULL
            AND field_arrow_schema IS NULL AND field_allocation_id IS NULL)
        OR (operation='DELETE_ROWS' AND target_schema_sha256=base_schema_sha256
            AND field_id IS NULL AND source_name IS NULL AND target_name IS NULL
            AND selected_row_ids IS NOT NULL AND cardinality(selected_row_ids) BETWEEN 1 AND 4096
            AND array_ndims(selected_row_ids)=1 AND array_lower(selected_row_ids,1)=1
            AND array_position(selected_row_ids,NULL) IS NULL AND target_row_count IS NOT NULL
            AND target_row_count>=0 AND target_row_count=row_count-cardinality(selected_row_ids)
            AND field_arrow_schema IS NULL AND field_allocation_id IS NULL)
        OR (operation='ADD_NULL_COLUMN' AND target_schema_sha256<>base_schema_sha256
            AND field_id IS NOT NULL AND source_name IS NULL
            AND target_name IS NOT NULL AND lower(target_name)<>'_pangrova_logical_row_id'
            AND selected_row_ids IS NULL AND target_row_count IS NULL
            AND field_arrow_schema IS NOT NULL AND octet_length(field_arrow_schema) BETWEEN 1 AND 65536
            AND field_allocation_id IS NOT NULL AND field_allocation_id ~ '^[0-9a-f]{64}$')
        OR (operation='CREATE_SCALAR_INDEX' AND target_schema_sha256=base_schema_sha256
            AND field_id IS NOT NULL AND field_id>=0 AND source_name IS NOT NULL
            AND lower(source_name)<>'_pangrova_logical_row_id' AND target_name IS NOT NULL
            AND selected_row_ids IS NULL AND target_row_count IS NULL AND row_count>0
            AND field_arrow_schema IS NULL AND field_allocation_id IS NULL)
    );

ALTER TABLE iceberg_object_owners
    ADD COLUMN index_publication_fingerprint TEXT UNIQUE REFERENCES managed_source_publications(fingerprint),
    DROP CONSTRAINT physical_object_owner_domain,
    DROP CONSTRAINT physical_object_owner_identity,
    ADD CONSTRAINT physical_object_owner_domain CHECK (
        num_nonnulls(write_fingerprint,compaction_fingerprint,maintenance_issuance_event,
                    maintenance_publication_fingerprint,worker_write_issuance_event,
                    ordinary_publication_fingerprint,index_publication_fingerprint)=1),
    ADD CONSTRAINT physical_object_owner_identity CHECK (
        (worker_write_issuance_event IS NULL AND maintenance_issuance_event IS NULL
            AND maintenance_publication_fingerprint IS NULL AND ordinary_publication_fingerprint IS NULL
            AND index_publication_fingerprint IS NULL
            AND maintenance_scope_sha256 IS NULL AND fingerprint=COALESCE(write_fingerprint,compaction_fingerprint))
        OR (maintenance_issuance_event IS NOT NULL AND maintenance_scope_sha256 IS NOT NULL
            AND maintenance_scope_sha256 ~ '^[0-9a-f]{64}$')
        OR (maintenance_publication_fingerprint IS NOT NULL AND maintenance_scope_sha256 IS NOT NULL
            AND maintenance_scope_sha256 ~ '^[0-9a-f]{64}$' AND fingerprint=maintenance_publication_fingerprint)
        OR (worker_write_issuance_event IS NOT NULL AND maintenance_scope_sha256 IS NULL)
        OR (ordinary_publication_fingerprint IS NOT NULL AND maintenance_scope_sha256 IS NULL
            AND fingerprint=ordinary_publication_fingerprint)
        OR (index_publication_fingerprint IS NOT NULL AND maintenance_scope_sha256 IS NULL
            AND fingerprint=index_publication_fingerprint));

-- Retain the independent Native observation request and actual returned bytes
-- on the existing original preparation. Its invocation row owns both digests.
ALTER TABLE managed_source_mutation_preparations
    ADD COLUMN index_observation_invocation_id TEXT UNIQUE REFERENCES managed_source_prepare_invocations(invocation_id),
    ADD COLUMN index_observation_request BYTEA,
    ADD COLUMN index_observation_response BYTEA,
    ADD CONSTRAINT managed_source_index_observation_shape CHECK (
        num_nonnulls(index_observation_invocation_id,index_observation_request,index_observation_response)=0
        OR (index_observation_invocation_id IS NOT NULL AND index_observation_request IS NOT NULL
            AND octet_length(index_observation_request) BETWEEN 1 AND 16777216
            AND (index_observation_response IS NULL
                OR octet_length(index_observation_response) BETWEEN 1 AND 16777216)));

-- The existing deterministic proposal identity derives separate official
-- transaction and segment UUIDs using the same framed SHA-256 as Java.
CREATE FUNCTION lance_scalar_index_uuid(fingerprint TEXT, domain TEXT) RETURNS UUID
LANGUAGE sql IMMUTABLE STRICT AS $$
    WITH digest AS (SELECT encode(sha256(int4send(octet_length(convert_to(domain,'UTF8')))
        ||convert_to(domain,'UTF8')||int4send(octet_length(convert_to(fingerprint,'UTF8')))
        ||convert_to(fingerprint,'UTF8')),'hex') AS h)
    SELECT (substr(h,1,8)||'-'||substr(h,9,4)||'-4'||substr(h,14,3)||'-'||
        to_hex((get_byte(decode(h,'hex'),8)&63)|128)||substr(h,19,2)||'-'||substr(h,21,12))::UUID FROM digest
$$;

CREATE FUNCTION lance_scalar_index_prefix(fingerprint TEXT) RETURNS TEXT
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT '_indices/'||lance_scalar_index_uuid(fingerprint,'pangrova-lance-scalar-index-uuid-v1')::TEXT||'/'
$$;

CREATE FUNCTION lance_scalar_index_transaction(fingerprint TEXT, base_version BIGINT) RETURNS TEXT
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT '_transactions/'||base_version::TEXT||'-'||
        lance_scalar_index_uuid(fingerprint,'pangrova-lance-scalar-index-transaction-v1')::TEXT||'.txn'
$$;

CREATE FUNCTION require_current_lance_index_owner(owner_fingerprint TEXT)
RETURNS managed_source_publications LANGUAGE plpgsql AS $$
DECLARE original managed_source_publications%ROWTYPE;
BEGIN
    SELECT p.* INTO original FROM managed_source_publications p
      JOIN managed_source_mutation_preparations m USING(fingerprint)
      JOIN managed_source_mutation_intents i ON i.execution_id=m.execution_id
      JOIN managed_source_prepare_invocations a ON a.invocation_id=m.invocation_id
      JOIN managed_source_heads h ON h.catalog_name=p.catalog_name AND h.catalog_incarnation=p.catalog_incarnation
          AND h.tenant_id=p.tenant_id AND h.schema_name=p.schema_name AND h.table_name=p.table_name
      JOIN execution_anchor x ON x.execution_id=p.execution_id
      JOIN catalog_definitions d ON d.name=p.catalog_name AND d.incarnation_id=p.catalog_incarnation
          AND d.revision=p.catalog_revision
      JOIN table_control_registry z ON z.catalog_name=p.catalog_name AND z.catalog_incarnation_id=p.catalog_incarnation
          AND z.catalog_revision=p.catalog_revision AND z.schema_name=p.schema_name AND z.table_name=p.table_name
      JOIN table_control_name_reservation n ON n.table_id=z.table_id AND n.catalog_name=z.catalog_name
          AND n.schema_name=z.schema_name AND n.table_name=z.table_name
      WHERE p.fingerprint=owner_fingerprint AND p.state='PREPARING' AND i.operation='CREATE_SCALAR_INDEX'
        AND p.execution_id=i.execution_id AND p.inherited_membership=i.base_membership_id
        AND p.dataset_uri LIKE 's3://%' AND p.exact_revision_scope_sha256=i.base_revision_scope_sha256
        AND m.response_bytes IS NOT NULL AND a.state='DRAINED' AND a.response_sha256=m.response_sha256
        AND m.transaction_uuid=lance_scalar_index_uuid(p.fingerprint,'pangrova-lance-scalar-index-transaction-v1')
        AND h.table_id=p.table_id AND h.dataset_uri=p.dataset_uri AND h.generation=p.generation
        AND h.revision=p.base_revision AND h.visible_version=p.base_version AND h.row_count=i.row_count
        AND h.schema_sha256=i.base_schema_sha256 AND sha256(h.payload)=i.base_payload_sha256
        AND z.state='ACTIVE' AND z.ownership_mode='MANAGED' AND z.format='LANCE'
        AND z.format_table_uuid=p.table_id AND z.format_location=p.dataset_uri
        AND d.state='ACTIVE' AND d.provider='lance' AND x.expires_at>clock_timestamp() AND x.recovery_drain_state<>2
        AND (x.fencing_token>p.intent_owner_token OR
             (x.fencing_token=p.intent_owner_token AND x.owner_id=p.intent_owner_id
                  AND x.owner_incarnation=p.intent_owner_incarnation))
      FOR SHARE OF p,m,i,a,h,x,d,z,n;
    IF NOT FOUND THEN RAISE EXCEPTION 'Original index outputs require their live joined BTree publication'; END IF;
    RETURN original;
END $$;

CREATE FUNCTION guard_lance_index_publication_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.index_publication_fingerprint IS NOT NULL THEN
        PERFORM require_current_lance_index_owner(NEW.index_publication_fingerprint);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER lance_index_publication_owner_insert BEFORE INSERT ON iceberg_object_owners
    FOR EACH ROW EXECUTE FUNCTION guard_lance_index_publication_owner();

CREATE FUNCTION require_original_lance_index_slot(s write_commit_reserved_objects,o iceberg_object_owners,
    inserting BOOLEAN) RETURNS void LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE; control_table UUID; relative TEXT; prefix TEXT;
BEGIN
    p:=require_current_lance_index_owner((o).index_publication_fingerprint);
    SELECT table_id INTO STRICT control_table FROM table_control_registry
      WHERE catalog_name=p.catalog_name AND catalog_incarnation_id=p.catalog_incarnation
        AND catalog_revision=p.catalog_revision AND schema_name=p.schema_name AND table_name=p.table_name
        AND state='ACTIVE' AND format='LANCE' AND format_table_uuid=p.table_id AND format_location=p.dataset_uri;
    IF (s).format_table_uuid IS NOT NULL OR (s).base_snapshot IS NOT NULL OR (s).issued_event IS NOT NULL
        OR (s).ordinary_slot_role IS NOT NULL OR (s).ordinary_data_ordinal IS NOT NULL
        OR (s).control_table_id<>control_table OR (s).execution_id<>p.execution_id
        OR (s).tenant_id<>p.tenant_id OR (s).catalog_name<>p.catalog_name
        OR (s).catalog_incarnation<>p.catalog_incarnation OR (s).catalog_revision<>p.catalog_revision
        OR (s).schema_name<>p.schema_name OR (s).table_name<>p.table_name
        OR (s).table_root<>p.dataset_uri OR (s).storage_scope<>p.exact_revision_scope_sha256
        OR (s).provider<>'S3' OR (s).object_key<>regexp_replace((s).uri,'^s3://[^/]+/','')
        OR left((s).uri,length(p.dataset_uri)+1)<>p.dataset_uri||'/' THEN
        RAISE EXCEPTION 'Index physical slot differs from its original accepted publication';
    END IF;
    relative:=substring((s).uri FROM length(p.dataset_uri)+2);
    prefix:=lance_scalar_index_prefix(p.fingerprint);
    IF starts_with(relative,prefix) AND length(relative)>length(prefix)
           AND relative~'^[A-Za-z0-9/_.=-]+$' AND relative!~'(^|/)[.]{1,2}(/|$)'
           AND relative!~'//|/$' THEN
        IF (s).bytes NOT BETWEEN 1 AND 67108864 OR (inserting AND
            (SELECT count(*)>=256 OR COALESCE(sum(w.bytes),0)+(s).bytes>67108864
                 FROM write_commit_reserved_objects w WHERE w.fingerprint=p.fingerprint
                    AND starts_with(w.uri,p.dataset_uri||'/'||prefix))) THEN
            RAISE EXCEPTION 'Index member exceeds its existing bounded original output roster';
        END IF;
    ELSIF relative IN (p.manifest_relative_path,lance_scalar_index_transaction(p.fingerprint,p.base_version)) THEN
        IF (s).bytes NOT BETWEEN 1 AND 8388608 THEN
            RAISE EXCEPTION 'Index metadata exceeds its existing bounded original output';
        END IF;
    ELSE RAISE EXCEPTION 'Index slot is not an original index or metadata member';
    END IF;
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
                  AND NEW.storage_scope=owner_row.worker_write_scope_sha256 AND NEW.provider='OSS'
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
                  AND ci.scope_sha256=NEW.storage_scope AND NEW.provider='OSS'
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

CREATE OR REPLACE FUNCTION verify_managed_source_schema_mutation_preparation() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    p managed_source_publications%ROWTYPE;
    i managed_source_mutation_intents%ROWTYPE;
    issued managed_source_prepare_invocations%ROWTYPE;
    observed managed_source_prepare_invocations%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Original source mutation evidence is immutable'; END IF;
    IF TG_OP='UPDATE' THEN
        IF (to_jsonb(NEW)-ARRAY['response_bytes','response_sha256','transaction_relative_path',
                'transaction_provider','transaction_scope_sha256','transaction_object_key','transaction_version_id',
                'transaction_size','transaction_sha256','row_observation_request','row_observation_response',
                'row_observation_sha256','row_observed_data_count','row_observed_data_sha256',
                'index_observation_invocation_id','index_observation_request','index_observation_response'])
              IS DISTINCT FROM
           (to_jsonb(OLD)-ARRAY['response_bytes','response_sha256','transaction_relative_path',
                'transaction_provider','transaction_scope_sha256','transaction_object_key','transaction_version_id',
                'transaction_size','transaction_sha256','row_observation_request','row_observation_response',
                'row_observation_sha256','row_observed_data_count','row_observed_data_sha256',
                'index_observation_invocation_id','index_observation_request','index_observation_response'])
           OR (OLD.response_bytes IS NOT NULL AND ROW(NEW.response_bytes,NEW.response_sha256)
                 IS DISTINCT FROM ROW(OLD.response_bytes,OLD.response_sha256))
           OR (OLD.row_observation_sha256 IS NOT NULL AND
                 ROW(NEW.row_observation_request,NEW.row_observation_response,NEW.row_observation_sha256,
                     NEW.row_observed_data_count,NEW.row_observed_data_sha256)
                 IS DISTINCT FROM ROW(OLD.row_observation_request,OLD.row_observation_response,
                     OLD.row_observation_sha256,OLD.row_observed_data_count,OLD.row_observed_data_sha256))
           OR (OLD.transaction_relative_path IS NOT NULL AND ROW(NEW.transaction_relative_path,NEW.transaction_provider,
                 NEW.transaction_scope_sha256,NEW.transaction_object_key,NEW.transaction_version_id,
                 NEW.transaction_size,NEW.transaction_sha256)
                 IS DISTINCT FROM ROW(OLD.transaction_relative_path,OLD.transaction_provider,
                 OLD.transaction_scope_sha256,OLD.transaction_object_key,OLD.transaction_version_id,
                 OLD.transaction_size,OLD.transaction_sha256)) THEN
            RAISE EXCEPTION 'Original source mutation evidence is immutable';
        END IF;
    END IF;
    IF TG_OP='UPDATE' AND ((OLD.index_observation_invocation_id IS NOT NULL AND
            ROW(NEW.index_observation_invocation_id,NEW.index_observation_request)
            IS DISTINCT FROM ROW(OLD.index_observation_invocation_id,OLD.index_observation_request))
        OR (OLD.index_observation_response IS NOT NULL AND
            NEW.index_observation_response IS DISTINCT FROM OLD.index_observation_response)) THEN
        RAISE EXCEPTION 'Original scalar index observation evidence is immutable';
    END IF;
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    SELECT * INTO i FROM managed_source_mutation_intents WHERE execution_id=NEW.execution_id;
    SELECT * INTO issued FROM managed_source_prepare_invocations WHERE invocation_id=NEW.invocation_id FOR SHARE;
    IF p.execution_id IS DISTINCT FROM i.execution_id OR p.inherited_membership IS DISTINCT FROM i.base_membership_id
        OR p.catalog_name<>i.catalog_name OR p.catalog_incarnation<>i.catalog_incarnation
        OR p.catalog_revision<>i.catalog_revision OR p.tenant_id<>i.tenant_id OR p.table_id<>i.table_id
        OR p.dataset_uri<>i.dataset_uri OR p.generation<>i.generation OR p.base_revision<>i.base_revision
        OR p.base_version<>i.base_version OR p.published_version<>i.target_version
        OR p.exact_revision_scope_sha256 IS DISTINCT FROM i.base_revision_scope_sha256
        OR p.manifest_relative_path <> '_pangrova/prepared/'||p.fingerprint||'.manifest'
        OR NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_intents c
            WHERE c.fingerprint=p.fingerprint AND c.base_membership=i.base_membership_id)
        OR issued.execution_id<>i.execution_id OR issued.fingerprint<>p.fingerprint OR issued.page_index<>0
        OR issued.after_path<>'' OR issued.request_sha256<>NEW.request_sha256 THEN
        RAISE EXCEPTION 'Source mutation requires the exact reserved source and original issued request';
    END IF;
    IF TG_OP='INSERT' AND (p.state<>'PREPARING' OR issued.state<>'ISSUED'
        OR NEW.response_bytes IS NOT NULL OR NEW.transaction_relative_path IS NOT NULL
        OR NEW.row_observation_sha256 IS NOT NULL OR NEW.index_observation_invocation_id IS NOT NULL) THEN
        RAISE EXCEPTION 'Source mutation issuance cannot contain later evidence';
    END IF;
    IF NEW.response_bytes IS NOT NULL AND
        (issued.state<>'DRAINED' OR issued.response_sha256 IS DISTINCT FROM NEW.response_sha256) THEN
        RAISE EXCEPTION 'Mutation response must match the original joined producer receipt';
    END IF;
    IF NEW.transaction_relative_path IS NOT NULL AND
        (NEW.transaction_scope_sha256<>p.exact_revision_scope_sha256
        OR NEW.transaction_provider<>upper(split_part(p.dataset_uri,'://',1))
        OR NEW.transaction_object_key<>regexp_replace(p.dataset_uri,'^[a-z0-9]+://[^/]+/','')
             ||'/'||NEW.transaction_relative_path) THEN
        RAISE EXCEPTION 'Source mutation transaction must retain its exact storage revision';
    END IF;
    IF NEW.row_observation_sha256 IS NOT NULL AND (
        i.operation<>'DELETE_ROWS' OR NEW.response_bytes IS NULL
        OR (SELECT count(*) FROM managed_source_mutation_outputs o
                WHERE o.fingerprint=p.fingerprint AND o.state='VERIFIED')<>2
        OR (OLD.row_observation_sha256 IS NULL AND p.state<>'PREPARING')
    ) THEN
        RAISE EXCEPTION 'Row mutation observation requires its original joined and verified candidate outputs';
    END IF;
    IF NEW.index_observation_invocation_id IS NOT NULL THEN
        SELECT * INTO observed FROM managed_source_prepare_invocations
            WHERE invocation_id=NEW.index_observation_invocation_id FOR SHARE;
        IF i.operation<>'CREATE_SCALAR_INDEX' OR NOT FOUND OR NEW.response_bytes IS NULL
            OR observed.fingerprint<>p.fingerprint OR observed.execution_id<>p.execution_id
            OR observed.page_index<>1 OR observed.after_path<>p.manifest_relative_path
            OR observed.request_sha256<>sha256(NEW.index_observation_request)
            OR NOT EXISTS (SELECT 1 FROM iceberg_object_owners o
                WHERE o.index_publication_fingerprint=p.fingerprint AND o.fingerprint=p.fingerprint)
            OR NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects w WHERE w.fingerprint=p.fingerprint
                AND starts_with(w.uri,p.dataset_uri||'/'||lance_scalar_index_prefix(p.fingerprint)))
            OR EXISTS (SELECT 1 FROM write_commit_reserved_objects w WHERE w.fingerprint=p.fingerprint
                AND w.state<>'VERIFIED')
            OR NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects w WHERE w.fingerprint=p.fingerprint
                AND w.uri=p.dataset_uri||'/'||p.manifest_relative_path AND w.state='VERIFIED')
            OR NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects w WHERE w.fingerprint=p.fingerprint
                AND w.uri=p.dataset_uri||'/'||lance_scalar_index_transaction(p.fingerprint,p.base_version)
                AND w.state='VERIFIED')
            OR (OLD.index_observation_invocation_id IS NULL AND p.state<>'PREPARING')
            OR (NEW.index_observation_response IS NULL AND observed.state<>'ISSUED')
            OR (NEW.index_observation_response IS NOT NULL AND
                (observed.state<>'DRAINED' OR observed.response_sha256<>sha256(NEW.index_observation_response))) THEN
            RAISE EXCEPTION 'Index observation requires its original independently issued candidate receipts';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION require_managed_lance_blob_source_seal() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE s managed_lance_blob_stages%ROWTYPE;
        row_intent managed_source_mutation_intents%ROWTYPE;
        row_preparation managed_source_mutation_preparations%ROWTYPE;
        index_publication managed_source_publications%ROWTYPE;
BEGIN
    SELECT * INTO s FROM managed_lance_blob_stages WHERE fingerprint=NEW.fingerprint;
    IF NOT FOUND THEN
        SELECT i.* INTO row_intent FROM managed_source_mutation_intents i
          JOIN managed_source_mutation_preparations m USING(execution_id)
          WHERE m.fingerprint=NEW.fingerprint AND i.operation='CREATE_SCALAR_INDEX';
        IF FOUND THEN
            SELECT * INTO row_preparation FROM managed_source_mutation_preparations WHERE fingerprint=NEW.fingerprint;
            SELECT * INTO index_publication FROM managed_source_publications WHERE fingerprint=NEW.fingerprint;
            IF row_preparation.index_observation_response IS NULL
                OR NEW.candidate_observation_sha256 IS DISTINCT FROM sha256(row_preparation.index_observation_response)
                OR NEW.invocation_id<>row_preparation.invocation_id
                OR NEW.response_sha256 IS DISTINCT FROM row_preparation.response_sha256
                OR NOT EXISTS (SELECT 1 FROM managed_source_prepare_invocations a
                    WHERE a.invocation_id=row_preparation.index_observation_invocation_id AND a.state='DRAINED'
                      AND a.response_sha256=NEW.candidate_observation_sha256 AND a.fingerprint=NEW.fingerprint)
                OR EXISTS (SELECT 1 FROM managed_source_exact_closure_members b
                    WHERE b.fingerprint=row_intent.base_membership_id AND NOT EXISTS
                      (SELECT 1 FROM managed_source_exact_closure_members m WHERE m.fingerprint=NEW.fingerprint
                       AND m.relative_path=b.relative_path AND m.receipt_fingerprint=b.receipt_fingerprint))
                OR EXISTS (SELECT 1 FROM write_commit_reserved_objects w WHERE w.fingerprint=NEW.fingerprint
                    AND w.state<>'VERIFIED')
                OR EXISTS (SELECT 1 FROM write_commit_reserved_objects w WHERE w.fingerprint=NEW.fingerprint
                    AND starts_with(w.uri,index_publication.dataset_uri||'/'||lance_scalar_index_prefix(NEW.fingerprint))
                    AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_receipts r
                        JOIN managed_source_exact_closure_members m
                            ON m.receipt_fingerprint=r.fingerprint AND m.relative_path=r.relative_path
                        WHERE r.fingerprint=NEW.fingerprint AND m.fingerprint=NEW.fingerprint
                          AND r.relative_path=substring(w.uri FROM length(index_publication.dataset_uri)+2)
                          AND r.provider=w.provider AND r.scope_sha256=w.storage_scope AND r.object_key=w.object_key
                          AND r.version_id=w.object_version AND r.size_bytes=w.bytes
                          AND r.content_sha256=encode(w.sha256,'hex')))
                OR EXISTS (SELECT 1 FROM managed_source_exact_closure_members m WHERE m.fingerprint=NEW.fingerprint
                    AND NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_members b
                        WHERE b.fingerprint=row_intent.base_membership_id AND b.relative_path=m.relative_path
                          AND b.receipt_fingerprint=m.receipt_fingerprint)
                    AND NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects w
                        WHERE w.fingerprint=NEW.fingerprint AND w.state='VERIFIED'
                          AND starts_with(w.uri,index_publication.dataset_uri||'/'||lance_scalar_index_prefix(NEW.fingerprint))
                          AND m.receipt_fingerprint=NEW.fingerprint
                          AND m.relative_path=substring(w.uri FROM length(index_publication.dataset_uri)+2)))
                OR NEW.data_count<>(SELECT count(*) FROM managed_source_exact_closure_members
                    WHERE fingerprint=row_intent.base_membership_id)
                    +(SELECT count(*) FROM write_commit_reserved_objects w WHERE w.fingerprint=NEW.fingerprint
                        AND starts_with(w.uri,index_publication.dataset_uri||'/'||lance_scalar_index_prefix(NEW.fingerprint)))
                OR NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects w
                    JOIN managed_source_exact_closure_receipts r ON r.fingerprint=w.fingerprint
                    WHERE w.fingerprint=NEW.fingerprint AND w.state='VERIFIED'
                      AND w.uri=index_publication.dataset_uri||'/'||index_publication.manifest_relative_path
                      AND r.relative_path=index_publication.manifest_relative_path AND r.provider=w.provider
                      AND r.scope_sha256=w.storage_scope AND r.object_key=w.object_key
                      AND r.version_id=w.object_version AND r.size_bytes=w.bytes
                      AND r.content_sha256=encode(w.sha256,'hex'))
                OR NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects w WHERE w.fingerprint=NEW.fingerprint
                    AND w.state='VERIFIED' AND w.uri=index_publication.dataset_uri||'/'||
                        lance_scalar_index_transaction(NEW.fingerprint,index_publication.base_version)
                    AND row_preparation.transaction_relative_path=
                        lance_scalar_index_transaction(NEW.fingerprint,index_publication.base_version)
                    AND row_preparation.transaction_provider=w.provider
                    AND row_preparation.transaction_scope_sha256=w.storage_scope
                    AND row_preparation.transaction_object_key=w.object_key
                    AND row_preparation.transaction_version_id=w.object_version
                    AND row_preparation.transaction_size=w.bytes
                    AND row_preparation.transaction_sha256=encode(w.sha256,'hex'))
            THEN RAISE EXCEPTION 'Index seal requires its original independently observed DATA and INDEX closure'; END IF;
            RETURN NEW;
        END IF;
        SELECT i.* INTO row_intent FROM managed_source_mutation_intents i
          JOIN managed_source_mutation_preparations m USING(execution_id)
          WHERE m.fingerprint=NEW.fingerprint AND i.operation='DELETE_ROWS';
        IF FOUND THEN
            SELECT * INTO row_preparation FROM managed_source_mutation_preparations
                WHERE fingerprint=NEW.fingerprint;
            IF row_preparation.row_observation_sha256 IS NULL
                OR NEW.candidate_observation_sha256 IS DISTINCT FROM row_preparation.row_observation_sha256
                OR NEW.invocation_id<>row_preparation.invocation_id
                OR NEW.response_sha256 IS DISTINCT FROM row_preparation.response_sha256
                OR NEW.data_count IS DISTINCT FROM row_preparation.row_observed_data_count
                OR NEW.data_sha256 IS DISTINCT FROM row_preparation.row_observed_data_sha256
                OR EXISTS(SELECT 1 FROM managed_source_exact_closure_members m
                    WHERE m.fingerprint=NEW.fingerprint
                      AND NOT EXISTS(SELECT 1 FROM managed_source_exact_closure_members b
                        WHERE b.fingerprint=row_intent.base_membership_id
                          AND b.relative_path=m.relative_path AND b.receipt_fingerprint=m.receipt_fingerprint))
            THEN RAISE EXCEPTION 'Row mutation seal requires its original independently observed inherited members';
            END IF;
        ELSIF NEW.candidate_observation_sha256 IS NOT NULL THEN
            RAISE EXCEPTION 'Candidate observation belongs only to an enrolled mutation or Blob stage';
        END IF;
        RETURN NEW;
    END IF;
    -- V191 independently proves the DRAINED invocation, manifest size/hash
    -- and complete read seal. V289 additionally joins the actual Blob stage.
    IF s.retirement_bytes IS NULL OR s.candidate_observation_bytes IS NULL
        OR NEW.invocation_id<>s.invocation_id
        OR NEW.response_sha256 IS DISTINCT FROM sha256(s.retirement_bytes)
        OR NEW.candidate_observation_sha256 IS DISTINCT FROM sha256(s.candidate_observation_bytes)
        OR (SELECT count(*) FROM managed_lance_blob_stage_members m
            WHERE m.fingerprint=s.fingerprint AND m.state='VERIFIED')<>s.member_count
        OR (SELECT count(*) FROM managed_source_objects o WHERE o.fingerprint=s.fingerprint)<>s.member_count
        OR NEW.data_count<>s.member_count-2
        OR EXISTS (SELECT 1 FROM managed_lance_blob_stage_members m
            LEFT JOIN managed_source_objects o USING(fingerprint,relative_path)
            WHERE m.fingerprint=s.fingerprint AND (o.relative_path IS NULL
                OR o.purpose<>'SOURCE' OR o.size_bytes<>m.bytes))
        OR EXISTS (SELECT 1 FROM managed_lance_blob_stage_members m
            LEFT JOIN managed_source_exact_closure_receipts r USING(fingerprint,relative_path)
            WHERE m.fingerprint=s.fingerprint AND m.role<>'TRANSACTION'
                AND (r.relative_path IS NULL OR r.provider<>m.provider OR r.scope_sha256<>m.scope_sha256
                    OR r.object_key<>m.object_key OR r.version_id<>m.version_id
                    OR r.size_bytes<>m.bytes OR r.content_sha256<>m.sha256))
        OR EXISTS (SELECT 1 FROM managed_lance_blob_stage_members m
            LEFT JOIN managed_source_exact_closure_members r USING(fingerprint,relative_path)
            WHERE m.fingerprint=s.fingerprint AND m.role IN ('DATA','MEDIA')
                AND (r.relative_path IS NULL OR r.receipt_fingerprint<>s.fingerprint))
    THEN
        RAISE EXCEPTION 'Managed Blob source seal requires the original retired and observed exact cohort';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION require_schema_mutation_adoption() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    m managed_source_mutation_preparations%ROWTYPE;
    i managed_source_mutation_intents%ROWTYPE;
BEGIN
    IF NEW.state<>'ACCEPTED' OR OLD.state='ACCEPTED' THEN RETURN NEW; END IF;
    SELECT * INTO m FROM managed_source_mutation_preparations WHERE fingerprint=NEW.fingerprint;
    IF NOT FOUND THEN
        IF EXISTS(SELECT 1 FROM managed_source_mutation_intents si
             WHERE si.execution_id=NEW.execution_id) THEN
            RAISE EXCEPTION 'Schema mutation lacks its original durable preparation';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO i FROM managed_source_mutation_intents WHERE execution_id=m.execution_id;
    IF m.transaction_relative_path IS NULL OR m.response_bytes IS NULL
        OR NEW.schema_sha256<>i.target_schema_sha256 OR NEW.payload<>i.target_payload
        OR NEW.row_count<>(CASE WHEN i.operation='DELETE_ROWS' THEN i.target_row_count ELSE i.row_count END)
        OR NEW.published_version<>i.target_version
        OR (i.operation='DELETE_ROWS' AND m.row_observation_sha256 IS NULL)
        OR (i.operation='CREATE_SCALAR_INDEX' AND m.index_observation_response IS NULL)
        OR NOT EXISTS(SELECT 1 FROM managed_source_exact_closure_seals s
            WHERE s.fingerprint=m.fingerprint AND s.invocation_id=m.invocation_id
                AND s.response_sha256=m.response_sha256
                AND s.candidate_observation_sha256 IS NOT DISTINCT FROM
                  CASE WHEN i.operation='CREATE_SCALAR_INDEX' THEN sha256(m.index_observation_response)
                       ELSE m.row_observation_sha256 END) THEN
        RAISE EXCEPTION 'Source mutation acceptance requires its exact joined candidate and adoption evidence';
    END IF;
    RETURN NEW;
END;
$$;
