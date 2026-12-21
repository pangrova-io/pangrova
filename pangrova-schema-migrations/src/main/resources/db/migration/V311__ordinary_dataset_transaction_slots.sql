-- Extend the same immutable V156 issuance and V192/V245 physical slot ledger.
-- DATA and official TRANSACTION bytes retain independent original provider receipts.
-- No extra journal, table, state, storage authority or publication path.
CREATE FUNCTION ordinary_transaction_extent_valid(allocation jsonb) RETURNS boolean
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE extent jsonb; prefix TEXT; maximum TEXT; data_uri TEXT; marker TEXT; root TEXT; relative TEXT;
BEGIN
    IF NOT (allocation ? 'ordinaryTransaction') THEN RETURN true; END IF;
    extent:=allocation->'ordinaryTransaction';
    IF allocation->>'provider' IS DISTINCT FROM 'lance' OR allocation ? 'outputLocations'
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
        OR data_uri!~'^oss://[^/]+/.+/data/attempt-[0-9a-f]{64}[.]lance$'
    THEN RETURN false; END IF;
    marker:=regexp_replace(data_uri,'^.*/data/(attempt-[0-9a-f]{64})[.]lance$','\1');
    root:=regexp_replace(data_uri,'/data/attempt-[0-9a-f]{64}[.]lance$','');
    IF left(prefix,length(root)+1) IS DISTINCT FROM root||'/' THEN RETURN false; END IF;
    relative:=substring(prefix FROM length(root)+2);
    RETURN relative~'^(?:[a-zA-Z0-9._=-]+/)+attempt-[0-9a-f]{64}$'
        AND relative!~'(^|/)[.]{1,2}(/|$)' AND right(prefix,length(marker)+1)='/'||marker;
END $$;

ALTER TABLE task_state_journal DROP CONSTRAINT physical_write_requires_issuance,
    ADD CONSTRAINT physical_write_requires_issuance CHECK (physical_write_allocation IS NULL
        OR (admission_seal IS NOT NULL AND state='SCHEDULED' AND jsonb_typeof(physical_write_allocation)='object'
            AND physical_write_allocation ?& ARRAY['tenantId','provider','catalogName','catalogIncarnation',
                'catalogRevision','targetTable','outputHandleSha256','baseSnapshotId','writeId','generation',
                'objectLocation','allocationSha256']
            AND physical_write_allocation - ARRAY['tenantId','provider','catalogName','catalogIncarnation',
                'catalogRevision','targetTable','outputHandleSha256','baseSnapshotId','writeId','generation',
                'objectLocation','allocationSha256','outputLocations','ordinaryTransaction']='{}'::jsonb
            AND physical_write_output_locations_valid(physical_write_allocation)
            AND ordinary_transaction_extent_valid(physical_write_allocation)));
ALTER TABLE retired_physical_write_issuance ADD CONSTRAINT retired_ordinary_transaction_extent_valid
    CHECK (ordinary_transaction_extent_valid(physical_write_allocation));

ALTER TABLE write_commit_reserved_objects ADD COLUMN ordinary_slot_role TEXT
    CHECK (ordinary_slot_role IN ('DATA','TRANSACTION'));
CREATE UNIQUE INDEX ordinary_one_slot_per_role ON write_commit_reserved_objects(fingerprint,ordinary_slot_role)
    WHERE ordinary_slot_role IS NOT NULL;

CREATE FUNCTION guard_original_ordinary_slot_role() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.ordinary_slot_role IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM iceberg_object_owners o WHERE o.fingerprint=NEW.fingerprint
            AND o.worker_write_issuance_event IS NOT NULL)
    THEN RAISE EXCEPTION 'Ordinary slot role requires its original ordinary owner'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER original_ordinary_slot_role BEFORE INSERT OR UPDATE ON write_commit_reserved_objects
    FOR EACH ROW EXECUTE FUNCTION guard_original_ordinary_slot_role();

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
        OR (s).storage_scope IS DISTINCT FROM (o).worker_write_scope_sha256 OR (s).provider<>'OSS'
        OR (s).object_key IS DISTINCT FROM regexp_replace((s).uri,'^oss://[^/]+/','')
    THEN RAISE EXCEPTION 'Ordinary slot differs from its original managed owner'; END IF;

    -- Existing data-only issuance history never gains a transaction slot.
    IF (s).ordinary_slot_role='DATA' OR ((s).ordinary_slot_role IS NULL AND extent IS NULL) THEN
        IF (s).uri IS DISTINCT FROM original.uri OR (s).bytes NOT BETWEEN 1 AND (o).worker_write_file_bytes
        THEN RAISE EXCEPTION 'Ordinary data slot differs from its original bounded managed file'; END IF;
    ELSIF (s).ordinary_slot_role='TRANSACTION' THEN
        IF extent IS NULL OR NOT ordinary_transaction_extent_valid(allocation)
            OR (s).uri IS DISTINCT FROM (extent->>'prefix')||'/transaction-'||encode((s).sha256,'hex')||'.pb'
            OR (s).bytes NOT BETWEEN 1 AND (extent->>'maximumBytes')::BIGINT
            OR NOT EXISTS (SELECT 1 FROM write_commit_reserved_objects data
                WHERE data.fingerprint=(s).fingerprint AND data.ordinary_slot_role='DATA'
                  AND data.uri=original.uri AND data.state='VERIFIED')
        THEN RAISE EXCEPTION 'Ordinary transaction requires its original verified data and bounded official sidecar'; END IF;
    ELSE RAISE EXCEPTION 'Original ordinary role is missing';
    END IF;
END $$;
