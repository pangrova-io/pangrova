-- Retain the real official Native freeze observation on the existing V322
-- VERIFIED event object. No new table, write state, or ordinary slot semantics.
ALTER TABLE write_commit_reserved_objects ADD COLUMN realtime_event_terminal JSONB,
    ADD CONSTRAINT realtime_event_terminal_role CHECK(realtime_event_terminal IS NULL OR
        (realtime_event_slot IS NOT NULL AND state='VERIFIED' AND jsonb_typeof(realtime_event_terminal)='object'));
CREATE INDEX realtime_event_original_execution ON write_commit_reserved_objects(execution_id)
    WHERE realtime_event_slot IS NOT NULL;

CREATE FUNCTION require_realtime_event_terminal(s write_commit_reserved_objects,o iceberg_object_owners)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE t jsonb:=s.realtime_event_terminal; n jsonb;
BEGIN
    n:=t->'observation';
    IF NOT(o.worker_realtime_event) OR s.realtime_event_slot IS NULL OR s.state<>'VERIFIED'
        OR t IS NULL OR NOT(t ?& ARRAY['commitFingerprint','taskId','stageSha256','fragmentSha256',
            'eventStoreIncarnation','shardId','baseVersion','shardVersion','writerEpoch','matchedRows','observation'])
        OR t-ARRAY['commitFingerprint','taskId','stageSha256','fragmentSha256','eventStoreIncarnation',
            'shardId','baseVersion','shardVersion','writerEpoch','matchedRows','observation']<>'{}'::jsonb
        OR EXISTS(SELECT 1 FROM jsonb_each(t) v WHERE v.value='null'::jsonb)
        OR t->>'commitFingerprint'!~'^[0-9a-f]{64}$' OR t->>'stageSha256'!~'^[0-9a-f]{64}$'
        OR t->>'fragmentSha256' IS DISTINCT FROM encode(s.sha256,'hex')
        OR t->>'shardId' IS DISTINCT FROM s.realtime_event_slot->>'shardId'
        OR btrim(t->>'taskId')='' OR length(t->>'taskId')>255
        OR btrim(t->>'eventStoreIncarnation')='' OR length(t->>'eventStoreIncarnation')>1024
        OR EXISTS(SELECT 1 FROM jsonb_each(t) v WHERE v.key IN('baseVersion','shardVersion','writerEpoch','matchedRows')
            AND (jsonb_typeof(v.value)<>'number' OR v.value::text!~'^[1-9][0-9]*$'
                OR v.value::numeric>9223372036854775807))
        OR (t->>'matchedRows')::bigint IS DISTINCT FROM (s.realtime_event_slot->>'rows')::bigint
        OR (t->>'matchedRows')::bigint NOT BETWEEN 1 AND 10000
        OR jsonb_typeof(n)<>'object' OR NOT(n ?& ARRAY['ownerId','ownerIncarnation','fencingToken','workerId',
            'workerAdmissionDomain','workerIncarnation','nativeRequestSha256','insertedRows'])
        OR n-ARRAY['ownerId','ownerIncarnation','fencingToken','workerId','workerAdmissionDomain',
            'workerIncarnation','nativeRequestSha256','insertedRows']<>'{}'::jsonb
        OR EXISTS(SELECT 1 FROM jsonb_each(n) v WHERE v.value='null'::jsonb)
        OR n->>'nativeRequestSha256'!~'^[0-9a-f]{64}$'
        OR n->>'workerAdmissionDomain'!~'^[0-9a-f-]{36}$' OR n->>'workerIncarnation'!~'^[0-9a-f-]{36}$'
        OR jsonb_typeof(n->'fencingToken')<>'number' OR n->>'fencingToken'!~'^[1-9][0-9]*$'
        OR jsonb_typeof(n->'insertedRows')<>'number' OR n->>'insertedRows'!~'^(0|[1-9][0-9]*)$'
        OR (n->>'insertedRows')::bigint>(t->>'matchedRows')::bigint
    THEN RAISE EXCEPTION 'Invalid original terminal Native event observation'; END IF;
    -- The same original owner/seal, actual joined task, current publication
    -- fence and registered Native Worker are checked before the terminal slot is written.
    PERFORM 1 FROM write_commit_journal w
      JOIN execution_anchor x ON x.execution_id=w.query_id
      JOIN cdc_prepared_worker_execution p ON p.execution_id=w.query_id AND p.commit_fingerprint=w.commit_fingerprint
        AND p.original_owner=w.owner_id AND p.original_incarnation=w.owner_incarnation
        AND p.original_token=w.execution_fencing_token
      JOIN physical_write_issuance_inventory i ON i.event_id=o.worker_write_issuance_event AND i.query_id=w.query_id
        AND i.task_id=p.task_id AND i.coordinator_id=p.original_owner AND i.owner_incarnation=p.original_incarnation
        AND i.owner_fencing_token=p.original_token AND encode(sha256(i.admission_seal),'hex')=s.fingerprint
      JOIN worker_registry r ON r.worker_id=n->>'workerId'
        AND r.admission_domain_id=n->>'workerAdmissionDomain' AND r.incarnation_id=n->>'workerIncarnation'
      WHERE w.query_id=s.execution_id AND w.state='PENDING' AND w.publication_started AND w.write_mode='CDC_EVENT_APPEND'
        AND w.commit_fingerprint=t->>'commitFingerprint' AND w.tenant_id=s.tenant_id AND w.catalog_name=s.catalog_name
        AND w.table_name=s.schema_name||'.'||s.table_name AND w.base_snapshot_id=(t->>'baseVersion')::bigint
        AND w.published_version IS NULL AND w.manifest_sha256 IS NULL AND p.task_id=t->>'taskId'
        AND x.owner_id=n->>'ownerId' AND x.owner_incarnation=n->>'ownerIncarnation'
        AND x.fencing_token=(n->>'fencingToken')::bigint AND x.expires_at>clock_timestamp()
        AND i.physical_write_allocation->'realtimeEventExtent'->>'sourceProvider'=w.cdc_source_provider
        AND i.physical_write_allocation->'realtimeEventExtent'->>'sourceIncarnation'=w.cdc_source_incarnation
        AND EXISTS(SELECT 1 FROM unnest(w.fragments) f WHERE encode(sha256(f),'hex')=t->>'stageSha256')
      FOR SHARE OF w,x,p,r;
    IF NOT FOUND THEN RAISE EXCEPTION 'Terminal event requires its exact current original joined publication'; END IF;
END $$;

CREATE OR REPLACE FUNCTION guard_realtime_event_slot() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE o iceberg_object_owners%ROWTYPE; original RECORD; e jsonb; f jsonb;
BEGIN
    SELECT * INTO STRICT o FROM iceberg_object_owners WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    IF NOT o.worker_realtime_event OR NEW.realtime_event_slot IS NULL
    THEN RAISE EXCEPTION 'Realtime slot requires its independent original owner'; END IF;
    -- The sole new transition is an immutable Native terminal observation on the
    -- already VERIFIED source slot. It does not reopen the original Worker stage.
    IF TG_OP='UPDATE' AND OLD.realtime_event_terminal IS NULL AND NEW.realtime_event_terminal IS NOT NULL THEN
        IF OLD.state<>'VERIFIED' OR (to_jsonb(NEW)-'realtime_event_terminal')
            IS DISTINCT FROM (to_jsonb(OLD)-'realtime_event_terminal')
        THEN RAISE EXCEPTION 'Terminal event observation cannot change its original VERIFIED slot'; END IF;
        PERFORM require_realtime_event_terminal(NEW,o);
        RETURN NEW;
    END IF;
    IF NEW.realtime_event_terminal IS NOT NULL OR (TG_OP='UPDATE' AND OLD.realtime_event_terminal IS NOT NULL) THEN
        RAISE EXCEPTION 'Original terminal event observation is immutable';
    END IF;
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

-- The compact receipt and immutable physical slots survive redo retirement. Each
-- source interval owns exactly its complete actual decoded event count; an
-- original typed empty interval has zero slots and zero events. The pending
-- journal additionally proves every nonempty stage belongs to its original byte vector.
CREATE FUNCTION realtime_event_terminal_cohort(execution TEXT, commit_hash TEXT, base BIGINT,
        evidence JSONB, fragments BYTEA[]) RETURNS boolean LANGUAGE plpgsql STABLE AS $$
DECLARE r jsonb;
BEGIN
    IF evidence IS NULL OR jsonb_typeof(evidence->'ranges') IS DISTINCT FROM 'array'
        OR jsonb_array_length(evidence->'ranges')=0 THEN RETURN false; END IF;
    IF EXISTS(SELECT 1 FROM write_commit_reserved_objects s WHERE s.execution_id=execution
            AND s.realtime_event_slot IS NOT NULL AND (s.state<>'VERIFIED' OR s.realtime_event_terminal IS NULL
                OR s.realtime_event_terminal->>'commitFingerprint' IS DISTINCT FROM commit_hash
                OR (s.realtime_event_terminal->>'baseVersion')::bigint IS DISTINCT FROM base
                OR (s.realtime_event_terminal->>'matchedRows')::bigint IS DISTINCT FROM
                    (s.realtime_event_slot->>'rows')::bigint
                OR (fragments IS NOT NULL AND NOT EXISTS(SELECT 1 FROM unnest(fragments) f
                    WHERE encode(sha256(f),'hex')=s.realtime_event_terminal->>'stageSha256'))
                OR NOT EXISTS(SELECT 1 FROM jsonb_array_elements(evidence->'ranges') v
                    WHERE v->'range'->>'topic'=s.realtime_event_slot->>'topic'
                    AND (v->'range'->>'partition')::int=(s.realtime_event_slot->>'partition')::int
                    AND (v->'range'->>'startOffset')::bigint<=(s.realtime_event_slot->>'firstOffset')::bigint
                    AND (v->'range'->>'endOffset')::bigint>=(s.realtime_event_slot->>'lastOffsetExclusive')::bigint)))
        OR EXISTS(SELECT 1 FROM write_commit_reserved_objects s WHERE s.execution_id=execution
            AND s.realtime_event_slot IS NOT NULL GROUP BY s.realtime_event_terminal->>'stageSha256' HAVING count(*)>1)
    THEN RETURN false; END IF;
    FOR r IN SELECT value FROM jsonb_array_elements(evidence->'ranges') LOOP
        IF (r->>'decodedEnvelopes')::bigint IS DISTINCT FROM (SELECT COALESCE(sum(
                (s.realtime_event_terminal->>'matchedRows')::bigint),0)
            FROM write_commit_reserved_objects s WHERE s.execution_id=execution AND s.realtime_event_slot IS NOT NULL
              AND r->'range'->>'topic'=s.realtime_event_slot->>'topic'
              AND (r->'range'->>'partition')::int=(s.realtime_event_slot->>'partition')::int
              AND (r->'range'->>'startOffset')::bigint<=(s.realtime_event_slot->>'firstOffset')::bigint
              AND (r->'range'->>'endOffset')::bigint>=(s.realtime_event_slot->>'lastOffsetExclusive')::bigint)
        THEN RETURN false; END IF;
    END LOOP;
    RETURN true;
END $$;

CREATE FUNCTION guard_realtime_event_commit_terminal() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.write_mode='CDC_EVENT_APPEND' AND NEW.state='COMMITTED'
        AND (TG_OP='INSERT' OR OLD.state<>'COMMITTED') THEN
        IF TG_OP='INSERT' OR NOT NEW.publication_started OR cardinality(NEW.fragments)=0
            OR NOT EXISTS(SELECT 1 FROM cdc_prepared_worker_execution p WHERE p.execution_id=NEW.query_id
                AND p.commit_fingerprint=NEW.commit_fingerprint AND p.original_owner=NEW.owner_id
                AND p.original_incarnation=NEW.owner_incarnation AND p.original_token=NEW.execution_fencing_token)
            OR NOT realtime_event_terminal_cohort(NEW.query_id,NEW.commit_fingerprint,NEW.base_snapshot_id,
                NEW.cdc_event_time_evidence,NEW.fragments)
        THEN RAISE EXCEPTION 'Realtime commit requires its complete immutable original terminal cohort'; END IF;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER realtime_event_commit_terminal BEFORE INSERT OR UPDATE ON write_commit_journal
    FOR EACH ROW EXECUTE FUNCTION guard_realtime_event_commit_terminal();
