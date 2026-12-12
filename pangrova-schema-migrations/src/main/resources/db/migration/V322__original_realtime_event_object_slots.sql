-- The independent CDC event output keeps the original V156 issued task and V310
-- object owner/slot ledger. Only its bounded private extent and fragment metadata
-- are added; ordinary file/transaction roles and all publication states are unchanged.
CREATE FUNCTION realtime_event_extent_valid(a jsonb) RETURNS boolean
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE e jsonb; r jsonb;
BEGIN
    IF NOT(a ? 'realtimeEventExtent') THEN RETURN true; END IF;
    e:=a->'realtimeEventExtent';
    IF jsonb_typeof(e)<>'object' OR a ? 'ordinaryTransaction' OR a ? 'outputLocations'
        OR NOT(e ?& ARRAY['stream','checkpointId','streamEpoch','sourceProvider','sourceIncarnation',
            'acceptedMembership','acceptedManifestSha256','authorizationSha256','maximumBytes','ranges'])
        OR EXISTS(SELECT 1 FROM jsonb_each(e) v WHERE v.value='null'::jsonb)
        OR e-ARRAY['stream','checkpointId','streamEpoch','sourceProvider','sourceIncarnation',
            'acceptedMembership','acceptedManifestSha256','authorizationSha256','maximumBytes','ranges']<>'{}'::jsonb
        OR a->>'provider'<>'lance' OR (a->>'baseSnapshotId')::bigint<=0
        OR a->>'generation'!~'^[0-9a-f]{64}$' OR a->>'writeId'!~'^[0-9a-f-]{36}$'
        OR a->>'objectLocation'!~'^(s3|oss)://[^/]+/.+/_pangrova/realtime-staging/[0-9a-f-]{36}/attempt-[0-9a-f]{64}$'
        OR right(a->>'objectLocation',length((a->>'writeId')||'/attempt-'||(a->>'generation')))
            IS DISTINCT FROM (a->>'writeId')||'/attempt-'||(a->>'generation')
        OR btrim(e->>'stream')='' OR btrim(e->>'checkpointId')='' OR (e->>'streamEpoch')::bigint<0
        OR btrim(e->>'sourceProvider')='' OR btrim(e->>'sourceIncarnation')=''
        OR e->>'acceptedMembership'!~'^[0-9a-f]{64}$' OR e->>'acceptedManifestSha256'!~'^[0-9a-f]{64}$'
        OR e->>'authorizationSha256'!~'^[0-9a-f]{64}$'
        OR (e->>'maximumBytes')::bigint NOT BETWEEN 1 AND 268435456
        OR jsonb_typeof(e->'ranges')<>'array' OR jsonb_array_length(e->'ranges') NOT BETWEEN 1 AND 256
    THEN RETURN false; END IF;
    FOR r IN SELECT value FROM jsonb_array_elements(e->'ranges') LOOP
        IF jsonb_typeof(r)<>'object' OR NOT(r ?& ARRAY['topic','partition','start','end'])
            OR EXISTS(SELECT 1 FROM jsonb_each(r) v WHERE v.value='null'::jsonb)
            OR r-ARRAY['topic','partition','start','end']<>'{}'::jsonb OR btrim(r->>'topic')=''
            OR (r->>'partition')::int<0 OR (r->>'start')::bigint<0 OR (r->>'end')::bigint<=(r->>'start')::bigint
        THEN RETURN false; END IF;
    END LOOP;
    RETURN true;
END $$;

ALTER TABLE task_state_journal DROP CONSTRAINT physical_write_requires_issuance,
    ADD CONSTRAINT physical_write_requires_issuance CHECK (physical_write_allocation IS NULL
        OR (admission_seal IS NOT NULL AND state='SCHEDULED' AND jsonb_typeof(physical_write_allocation)='object'
            AND physical_write_allocation ?& ARRAY['tenantId','provider','catalogName','catalogIncarnation',
                'catalogRevision','targetTable','outputHandleSha256','baseSnapshotId','writeId','generation',
                'objectLocation','allocationSha256']
            AND physical_write_allocation - ARRAY['tenantId','provider','catalogName','catalogIncarnation',
                'catalogRevision','targetTable','outputHandleSha256','baseSnapshotId','writeId','generation',
                'objectLocation','allocationSha256','outputLocations','ordinaryTransaction','realtimeEventExtent']='{}'::jsonb
            AND physical_write_output_locations_valid(physical_write_allocation)
            AND ordinary_transaction_extent_valid(physical_write_allocation)
            AND realtime_event_extent_valid(physical_write_allocation)));
ALTER TABLE retired_physical_write_issuance ADD CONSTRAINT retired_realtime_event_extent_valid
    CHECK(realtime_event_extent_valid(physical_write_allocation));

ALTER TABLE iceberg_object_owners ADD COLUMN worker_realtime_event BOOLEAN NOT NULL DEFAULT false,
    ADD CONSTRAINT event_owner_requires_original_worker CHECK(NOT worker_realtime_event
        OR (worker_write_issuance_event IS NOT NULL AND worker_write_file_bytes<=16777216));
ALTER TABLE write_commit_reserved_objects ADD COLUMN realtime_event_slot JSONB,
    ADD CONSTRAINT event_slot_separate_role CHECK(realtime_event_slot IS NULL OR
        (jsonb_typeof(realtime_event_slot)='object' AND ordinary_slot_role IS NULL
            AND format_table_uuid IS NULL AND base_snapshot IS NULL AND issued_event IS NULL));

CREATE FUNCTION require_live_realtime_event_owner(o iceberg_object_owners)
RETURNS TABLE(execution TEXT,tenant TEXT,catalog TEXT,incarnation TEXT,revision BIGINT,
    schema_name TEXT,table_name TEXT,control_table UUID,root TEXT,allocation jsonb)
LANGUAGE plpgsql AS $$
BEGIN
    RETURN QUERY
        SELECT t.query_id::text,h.tenant_id,h.catalog_name,h.catalog_incarnation,d.revision,
            h.schema_name,h.table_name,z.table_id,h.dataset_uri,t.physical_write_allocation
        FROM task_state_journal t
        JOIN execution_anchor x ON x.execution_id=t.query_id
        JOIN ingestion_stream_state s ON s.stream_name=t.physical_write_allocation->'realtimeEventExtent'->>'stream'
            AND s.tenant_id=t.physical_write_allocation->>'tenantId'
            AND s.checkpoint_id=t.physical_write_allocation->'realtimeEventExtent'->>'checkpointId'
            AND s.epoch=(t.physical_write_allocation->'realtimeEventExtent'->>'streamEpoch')::bigint
            AND s.source_provider=t.physical_write_allocation->'realtimeEventExtent'->>'sourceProvider'
            AND s.source_incarnation=t.physical_write_allocation->'realtimeEventExtent'->>'sourceIncarnation'
            AND s.target_table=t.physical_write_allocation->>'targetTable' AND s.lifecycle_state='RUNNING'
            AND s.creator_identity=(o).worker_write_principal
            AND s.stream_properties::jsonb->>'cdc.target.kind'='EVENT_TABLE'
        JOIN catalog_definitions d ON d.name=t.physical_write_allocation->>'catalogName'
        JOIN managed_source_heads h ON h.catalog_name=d.name AND h.catalog_incarnation=d.incarnation_id
            AND h.tenant_id=s.tenant_id AND d.name||'.'||h.schema_name||'.'||h.table_name=s.target_table
        JOIN managed_source_publications p ON p.fingerprint=t.physical_write_allocation->'realtimeEventExtent'->>'acceptedMembership'
            AND p.state='ACCEPTED' AND p.catalog_name=h.catalog_name AND p.catalog_incarnation=h.catalog_incarnation
            AND p.tenant_id=h.tenant_id AND p.table_id=h.table_id AND p.dataset_uri=h.dataset_uri
            AND p.published_version=h.visible_version AND p.generation=h.generation
            AND p.exact_revision_scope_sha256=(o).worker_write_scope_sha256
            AND encode(p.manifest_sha256,'hex')=t.physical_write_allocation->'realtimeEventExtent'->>'acceptedManifestSha256'
        JOIN table_control_registry z ON z.catalog_name=h.catalog_name AND z.schema_name=h.schema_name
            AND z.table_name=h.table_name AND z.format_table_uuid=h.table_id AND z.format_location=h.dataset_uri
        JOIN table_control_name_reservation n ON n.table_id=z.table_id AND n.catalog_name=z.catalog_name
            AND n.schema_name=z.schema_name AND n.table_name=z.table_name
        JOIN worker_registry w ON w.worker_id=t.worker_id AND w.host=t.worker_host AND w.http_port=t.worker_http_port
        WHERE (o).worker_realtime_event AND t.event_id=(o).worker_write_issuance_event
            AND t.state='SCHEDULED' AND t.report_sequence=0 AND t.recovery_drain_receipt IS NULL
            AND t.admission_seal IS NOT NULL AND encode(sha256(t.admission_seal),'hex')=(o).fingerprint
            AND (t.physical_write_allocation ? 'realtimeEventExtent') AND realtime_event_extent_valid(t.physical_write_allocation)
            AND t.physical_write_allocation->>'catalogIncarnation'=d.incarnation_id
            AND t.physical_write_allocation->>'catalogRevision'=d.revision::text
            AND t.physical_write_allocation->>'baseSnapshotId'=h.visible_version::text
            AND t.physical_write_allocation->>'objectLocation'=h.dataset_uri||'/_pangrova/realtime-staging/'||
                (t.physical_write_allocation->>'writeId')||'/attempt-'||(t.physical_write_allocation->>'generation')
            AND encode(sha256(h.payload),'hex')=(o).worker_write_source_sha256
            AND t.physical_write_allocation->'realtimeEventExtent'->>'authorizationSha256'=(o).worker_write_authorization_sha256
            AND d.state='ACTIVE' AND d.provider='lance'
            AND (d.allowed_tenants IS NULL OR d.allowed_tenants='[]'::jsonb OR d.allowed_tenants ? h.tenant_id)
            AND z.state='ACTIVE' AND z.ownership_mode='MANAGED' AND z.format='LANCE'
            AND z.catalog_incarnation_id=d.incarnation_id AND z.catalog_revision=d.revision
            AND h.dataset_uri~'^(s3|oss)://' AND x.owner_id=t.coordinator_id AND x.owner_incarnation=t.owner_incarnation
            AND x.fencing_token=t.owner_fencing_token AND x.recovery_drain_state<>2 AND x.expires_at>clock_timestamp()
            AND extract(epoch FROM clock_timestamp())*1000<(o).worker_write_deadline_ms
            AND NOT EXISTS(SELECT 1 FROM task_state_journal terminal WHERE terminal.query_id=t.query_id
                AND terminal.task_id=t.task_id AND terminal.owner_incarnation=t.owner_incarnation
                AND terminal.owner_fencing_token=t.owner_fencing_token AND terminal.report_sequence>0
                AND terminal.state IN('FINISHED','FAILED','CANCELLED'))
        FOR SHARE OF t,x,s,d,h,p,z,n,w;
    IF NOT FOUND THEN RAISE EXCEPTION 'Realtime stage requires its original active Worker and stream'; END IF;
END $$;

CREATE OR REPLACE FUNCTION guard_ordinary_dataset_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.worker_write_issuance_event IS NOT NULL THEN
        IF NEW.worker_realtime_event THEN PERFORM require_live_realtime_event_owner(NEW);
        ELSE PERFORM require_live_ordinary_dataset_owner(NEW); END IF;
    END IF;
    RETURN NEW;
END $$;

CREATE FUNCTION guard_realtime_event_slot() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE o iceberg_object_owners%ROWTYPE; original RECORD; e jsonb; f jsonb;
BEGIN
    SELECT * INTO STRICT o FROM iceberg_object_owners WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    IF NOT o.worker_realtime_event OR NEW.realtime_event_slot IS NULL
    THEN RAISE EXCEPTION 'Realtime slot requires its independent original owner'; END IF;
    IF TG_OP='UPDATE' AND (to_jsonb(NEW)-ARRAY['state','object_version'])
        IS DISTINCT FROM (to_jsonb(OLD)-ARRAY['state','object_version'])
    THEN RAISE EXCEPTION 'Realtime original allocation is immutable'; END IF;
    -- A joined original provider ACK may arrive after the live lease expired.
    IF TG_OP='UPDATE' AND OLD.state='STARTED' AND NEW.state='ACKNOWLEDGED' AND NEW.object_version IS NOT NULL THEN
        IF NOT EXISTS(SELECT 1 FROM physical_write_issuance_inventory i WHERE i.event_id=o.worker_write_issuance_event
            AND encode(sha256(i.admission_seal),'hex')=o.fingerprint AND i.query_id=NEW.execution_id
            AND i.physical_write_allocation ? 'realtimeEventExtent')
        THEN RAISE EXCEPTION 'Realtime original ACK has no retained issued task'; END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO STRICT original FROM require_live_realtime_event_owner(o);
    e:=original.allocation->'realtimeEventExtent'; f:=NEW.realtime_event_slot;
    IF NEW.execution_id IS DISTINCT FROM original.execution OR NEW.tenant_id IS DISTINCT FROM original.tenant
        OR NEW.catalog_name IS DISTINCT FROM original.catalog OR NEW.catalog_incarnation IS DISTINCT FROM original.incarnation
        OR NEW.catalog_revision IS DISTINCT FROM original.revision OR NEW.schema_name IS DISTINCT FROM original.schema_name
        OR NEW.table_name IS DISTINCT FROM original.table_name OR NEW.control_table_id IS DISTINCT FROM original.control_table
        OR NEW.table_root IS DISTINCT FROM original.root OR NEW.storage_scope IS DISTINCT FROM o.worker_write_scope_sha256
        OR NEW.provider<>upper(split_part(original.root,'://',1))
        OR NEW.uri IS DISTINCT FROM (original.allocation->>'objectLocation')||'/fragment-'||encode(NEW.sha256,'hex')||'.arrow'
        OR NEW.object_key IS DISTINCT FROM regexp_replace(NEW.uri,'^(s3|oss)://[^/]+/','')
        OR NEW.bytes NOT BETWEEN 1 AND o.worker_write_file_bytes
        OR NOT(f ?& ARRAY['topic','partition','firstOffset','lastOffsetExclusive','shardId','rows'])
        OR EXISTS(SELECT 1 FROM jsonb_each(f) v WHERE v.value='null'::jsonb)
        OR f-ARRAY['topic','partition','firstOffset','lastOffsetExclusive','shardId','rows']<>'{}'::jsonb
        OR btrim(f->>'topic')='' OR (f->>'partition')::int<0 OR (f->>'firstOffset')::bigint<0
        OR (f->>'lastOffsetExclusive')::bigint<=(f->>'firstOffset')::bigint OR (f->>'rows')::int<=0
        OR f->>'shardId'!~'^[0-9a-f]{32}$'
        OR NOT EXISTS(SELECT 1 FROM jsonb_array_elements(e->'ranges') r
            WHERE r->>'topic'=f->>'topic' AND (r->>'partition')::int=(f->>'partition')::int
                AND (r->>'start')::bigint<=(f->>'firstOffset')::bigint
                AND (r->>'end')::bigint>=(f->>'lastOffsetExclusive')::bigint)
    THEN RAISE EXCEPTION 'Realtime fragment differs from its original bounded event extent'; END IF;
    IF TG_OP='INSERT' THEN
        IF NEW.state<>'RESERVED' OR NEW.object_version IS NOT NULL OR
            COALESCE((SELECT sum(bytes) FROM write_commit_reserved_objects WHERE fingerprint=o.fingerprint),0)
                + NEW.bytes>(e->>'maximumBytes')::bigint
        THEN RAISE EXCEPTION 'Realtime stage exceeds its original grant or reservation state'; END IF;
    ELSIF NOT((OLD.state='RESERVED' AND NEW.state='STARTED' AND NEW.object_version IS NULL)
        OR (OLD.state='ACKNOWLEDGED' AND NEW.state='VERIFIED' AND NEW.object_version=OLD.object_version))
    THEN RAISE EXCEPTION 'Illegal realtime original slot transition'; END IF;
    RETURN NEW;
END $$;

-- The existing ordinary and maintenance trigger functions remain exactly as installed by V321.
DROP TRIGGER maintenance_object_slot_insert ON write_commit_reserved_objects;
DROP TRIGGER maintenance_object_slot_update ON write_commit_reserved_objects;
CREATE TRIGGER maintenance_object_slot_insert BEFORE INSERT ON write_commit_reserved_objects
    FOR EACH ROW WHEN(NEW.format_table_uuid IS NULL AND NEW.realtime_event_slot IS NULL)
    EXECUTE FUNCTION guard_managed_object_slot();
CREATE TRIGGER maintenance_object_slot_update BEFORE UPDATE ON write_commit_reserved_objects
    FOR EACH ROW WHEN(OLD.format_table_uuid IS NULL AND OLD.realtime_event_slot IS NULL)
    EXECUTE FUNCTION guard_managed_object_slot();
CREATE TRIGGER realtime_event_slot_insert BEFORE INSERT ON write_commit_reserved_objects
    FOR EACH ROW WHEN(NEW.realtime_event_slot IS NOT NULL) EXECUTE FUNCTION guard_realtime_event_slot();
CREATE TRIGGER realtime_event_slot_update BEFORE UPDATE ON write_commit_reserved_objects
    FOR EACH ROW WHEN(OLD.realtime_event_slot IS NOT NULL) EXECUTE FUNCTION guard_realtime_event_slot();
