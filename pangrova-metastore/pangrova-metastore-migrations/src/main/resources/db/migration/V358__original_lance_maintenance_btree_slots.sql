-- Extends the existing maintenance owner, not a new publication, grant, or state machine.
-- Existing ordinary finalizations retain exactly their manifest and transaction pair.
ALTER TABLE iceberg_object_owners
    ADD COLUMN lance_maintenance_index_roster JSONB,
    ADD CONSTRAINT lance_maintenance_index_original_owner CHECK (
        lance_maintenance_index_roster IS NULL OR maintenance_publication_fingerprint IS NOT NULL);

CREATE FUNCTION lance_maintenance_index_contains_slot(
    roster JSONB, uri TEXT, extent BIGINT, digest BYTEA)
RETURNS BOOLEAN LANGUAGE sql IMMUTABLE AS $$
    SELECT COALESCE(roster->'members' @> jsonb_build_array(
        jsonb_build_object('uri',uri,'bytes',extent,'sha256',encode(digest,'hex'))),false)
$$;

CREATE FUNCTION guard_lance_maintenance_index_roster() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    publication managed_source_publications%ROWTYPE;
    recorded JSONB;
    successor TEXT;
    prefix TEXT;
    members JSONB;
    entry JSONB;
    address TEXT;
    total BIGINT:=0;
    extent BIGINT;
    paths TEXT[]:=ARRAY[]::text[];
BEGIN
    IF NEW.lance_maintenance_index_roster IS NULL THEN RETURN NEW; END IF;
    publication:=require_live_maintenance_publication_object_owner(NEW.maintenance_publication_fingerprint,true);
    IF publication.dataset_uri NOT LIKE 's3://%' OR publication.state<>'PREPARING'
        OR NEW.fingerprint IS DISTINCT FROM publication.fingerprint
        OR NEW.maintenance_scope_sha256 IS DISTINCT FROM publication.exact_revision_scope_sha256 THEN
        RAISE EXCEPTION 'Indexed final output requires its current original S3 publication';
    END IF;
    SELECT r.details->'_worker_result'->'lance_roles'->'producer'->'indexedContributor' INTO recorded
        FROM table_control_maintenance_run r
        JOIN managed_source_prepare_invocations i ON i.fingerprint=publication.fingerprint
        WHERE r.run_id=publication.execution_id::uuid
          AND r.details->'_worker_result'->>'lance_fingerprint'=publication.fingerprint
          AND r.details->'_worker_result'->'lance_roles'->'producer'->'indexedContributor'
              = r.details->'_worker_result'->'lance_roles'->'observer'->'indexedContributor'
          AND i.execution_id=publication.execution_id AND i.state='ISSUED' AND i.page_index=1
          AND i.after_path='_pangrova/maintenance/finalization/producer'
          AND i.issued_owner_id=publication.intent_owner_id
          AND i.issued_owner_incarnation=publication.intent_owner_incarnation
          AND i.issued_owner_token=publication.intent_owner_token
        FOR SHARE OF r,i;
    IF NOT FOUND OR jsonb_typeof(recorded) IS DISTINCT FROM 'object' THEN
        RAISE EXCEPTION 'Indexed final output requires its original issued BTree producer';
    END IF;
    successor:=NEW.lance_maintenance_index_roster->>'successor';
    members:=NEW.lance_maintenance_index_roster->'members';
    IF jsonb_typeof(NEW.lance_maintenance_index_roster) IS DISTINCT FROM 'object'
        OR successor IS NULL OR successor !~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
        OR successor='00000000-0000-0000-0000-000000000000'
        OR successor IS NOT DISTINCT FROM recorded->>'segment'
        OR jsonb_typeof(recorded->'fieldId') IS DISTINCT FROM 'number'
        OR NEW.lance_maintenance_index_roster->'fieldId' IS DISTINCT FROM recorded->'fieldId'
        OR jsonb_typeof(members) IS DISTINCT FROM 'array' THEN
        RAISE EXCEPTION 'Indexed final output differs from its recorded BTree successor';
    END IF;
    IF jsonb_array_length(members) NOT BETWEEN 1 AND 64 THEN
        RAISE EXCEPTION 'Indexed final output requires a bounded nonempty roster';
    END IF;
    prefix:=publication.dataset_uri||'/_indices/'||successor||'/';
    FOR entry IN SELECT value FROM jsonb_array_elements(members) LOOP
        address:=entry->>'uri';
        IF jsonb_typeof(entry) IS DISTINCT FROM 'object'
            OR address IS NULL OR left(address,length(prefix))<>prefix
            OR substring(address,length(prefix)+1) !~ '^[A-Za-z0-9][A-Za-z0-9._-]*[.]lance$'
            OR address=ANY(paths) OR COALESCE(entry->>'bytes','') !~ '^[1-9][0-9]{0,7}$'
            OR COALESCE(entry->>'sha256','') !~ '^[0-9a-f]{64}$' THEN
            RAISE EXCEPTION 'Invalid or duplicate original BTree output';
        END IF;
        extent:=(entry->>'bytes')::BIGINT;
        IF entry IS DISTINCT FROM jsonb_build_object('uri',address,'bytes',extent,'sha256',entry->>'sha256') THEN
            RAISE EXCEPTION 'Noncanonical original BTree output';
        END IF;
        paths:=array_append(paths,address);
        total:=total+extent;
        IF total>67108864 THEN RAISE EXCEPTION 'Original BTree output exceeds its fixed byte bound'; END IF;
    END LOOP;
    IF NEW.lance_maintenance_index_roster IS DISTINCT FROM jsonb_build_object(
        'successor',successor,'fieldId',recorded->'fieldId','members',members) THEN
        RAISE EXCEPTION 'Noncanonical original BTree output roster';
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER lance_maintenance_index_roster_insert BEFORE INSERT ON iceberg_object_owners
    FOR EACH ROW EXECUTE FUNCTION guard_lance_maintenance_index_roster();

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
            OR NOT (
                (NEW.uri IN (publication.dataset_uri||'/'||publication.manifest_relative_path,
                    publication.dataset_uri||'/_transactions/'||publication.base_version::text||'-'||
                        publication.execution_id||'.txn') AND NEW.bytes BETWEEN 1 AND 8388608)
                OR lance_maintenance_index_contains_slot(owner_row.lance_maintenance_index_roster,
                    NEW.uri, NEW.bytes, NEW.sha256))
            OR (TG_OP='INSERT' AND publication.state<>'PREPARING') THEN
            RAISE EXCEPTION 'Final output slot differs from its original maintenance publication';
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
