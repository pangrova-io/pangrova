-- A merge prefix consists only of committed data-bearing receipts. The V332
-- immutable slots remain the sole owner of staged bytes and Native shard facts.
-- Keep the predecessor and exact aggregate grant inputs on the receipt itself.
ALTER TABLE write_commit_receipts
    ADD COLUMN realtime_merge_base VARCHAR(64),
    ADD COLUMN realtime_merge_predecessor VARCHAR(64) REFERENCES write_commit_receipts(commit_fingerprint),
    ADD COLUMN realtime_merge_stages BIGINT,
    ADD COLUMN realtime_merge_rows BIGINT,
    ADD COLUMN realtime_merge_bytes BIGINT,
    ADD CONSTRAINT realtime_merge_input_shape CHECK (
        num_nonnulls(realtime_merge_base, realtime_merge_predecessor, realtime_merge_stages,
            realtime_merge_rows, realtime_merge_bytes) = 0
        OR (cdc_write AND state='COMMITTED' AND write_mode IS NOT DISTINCT FROM 'CDC_EVENT_APPEND'
            AND cdc_commit_ordinal IS NOT NULL AND realtime_merge_base IS NOT NULL
            AND realtime_merge_base ~ '^[0-9a-f]{64}$'
            AND realtime_merge_predecessor IS DISTINCT FROM commit_fingerprint
            AND COALESCE(realtime_merge_stages,0)>0 AND realtime_merge_rows>=realtime_merge_stages
            AND realtime_merge_rows IS NOT NULL AND COALESCE(realtime_merge_bytes,0)>0));

CREATE INDEX realtime_merge_prefix
    ON write_commit_receipts (tenant_id,cdc_stream_id,cdc_source_epoch,realtime_merge_base,cdc_commit_ordinal DESC)
    WHERE realtime_merge_base IS NOT NULL;
CREATE UNIQUE INDEX realtime_merge_single_successor
    ON write_commit_receipts (tenant_id,cdc_stream_id,cdc_source_epoch,realtime_merge_base,
        COALESCE(realtime_merge_predecessor,''))
    WHERE realtime_merge_base IS NOT NULL;

CREATE FUNCTION seal_committed_realtime_merge_inputs() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    inputs RECORD;
BEGIN
    IF num_nonnulls(NEW.realtime_merge_base,NEW.realtime_merge_predecessor,NEW.realtime_merge_stages,
            NEW.realtime_merge_rows,NEW.realtime_merge_bytes)<>0 THEN
        RAISE EXCEPTION 'Realtime merge inputs are derived only by the original receipt owner';
    END IF;
    IF NEW.cdc_commit_ordinal IS NULL OR NOT NEW.cdc_write
        OR NOT realtime_event_terminal_cohort(NEW.query_id,NEW.commit_fingerprint,NEW.base_snapshot_id,
            NEW.cdc_event_time_evidence,NULL) THEN
        RAISE EXCEPTION 'Realtime merge requires the original complete committed cohort';
    END IF;
    -- Do not drop a missing physical issuance with an inner join. The same
    -- transaction must either retain every original input or roll back the ACK.
    SELECT count(*) AS stages, sum(s.bytes) AS bytes,
        sum((s.realtime_event_terminal->>'matchedRows')::bigint) AS rows,
        min(i.physical_write_allocation->'realtimeEventExtent'->>'acceptedMembership') AS membership,
        min(i.physical_write_allocation->'realtimeEventExtent'->>'acceptedManifestSha256') AS manifest_sha,
        min(s.storage_scope) AS storage_scope, min(s.catalog_incarnation) AS catalog_incarnation,
        min(s.table_root) AS table_root,
        count(DISTINCT ROW(s.control_table_id,s.storage_scope,s.catalog_incarnation,s.table_root,
            i.physical_write_allocation->'realtimeEventExtent'->>'acceptedMembership',
            i.physical_write_allocation->'realtimeEventExtent'->>'acceptedManifestSha256',
            s.realtime_event_terminal->>'eventStoreIncarnation')) AS identities,
        bool_and((s.tenant_id=NEW.tenant_id AND s.catalog_name=NEW.catalog_name
            AND s.schema_name||'.'||s.table_name=NEW.table_name
            AND o.worker_realtime_event AND i.query_id=NEW.query_id
            AND i.task_id=s.realtime_event_terminal->>'taskId'
            AND encode(sha256(i.admission_seal),'hex')=s.fingerprint
            AND i.physical_write_allocation->>'baseSnapshotId'=NEW.base_snapshot_id::text
            AND i.physical_write_allocation->'realtimeEventExtent'->>'stream'=NEW.cdc_stream_id
            AND i.physical_write_allocation->'realtimeEventExtent'->>'checkpointId'=NEW.cdc_source_epoch
            AND i.physical_write_allocation->'realtimeEventExtent'->>'sourceProvider'=NEW.cdc_source_provider
            AND i.physical_write_allocation->'realtimeEventExtent'->>'sourceIncarnation'=NEW.cdc_source_incarnation
            AND s.bytes>0 AND s.object_version IS NOT NULL) IS TRUE) AS exact
    INTO inputs
    FROM write_commit_reserved_objects s
    LEFT JOIN iceberg_object_owners o ON o.fingerprint=s.fingerprint
    LEFT JOIN physical_write_issuance_inventory i ON i.event_id=o.worker_write_issuance_event
    WHERE s.execution_id=NEW.query_id AND s.realtime_event_slot IS NOT NULL;
    IF inputs.stages=0 THEN RETURN NEW; END IF;
    IF inputs.exact IS NOT TRUE OR inputs.identities<>1 OR inputs.membership IS NULL THEN
        RAISE EXCEPTION 'Realtime merge requires one original accepted base and every exact stage';
    END IF;
    -- The Native terminal was observed under an earlier transaction. Hold the
    -- same catalog base through the actual CDC decision, including ACK storage.
    PERFORM 1 FROM managed_source_publications p JOIN managed_source_heads h
        USING(catalog_name,catalog_incarnation,tenant_id,schema_name,table_name,table_id,generation,dataset_uri)
    WHERE p.fingerprint=inputs.membership AND p.state='ACCEPTED'
        AND p.tenant_id=NEW.tenant_id AND p.catalog_name=NEW.catalog_name
        AND p.catalog_incarnation=inputs.catalog_incarnation AND p.dataset_uri=inputs.table_root
        AND p.schema_name||'.'||p.table_name=NEW.table_name AND h.visible_version=NEW.base_snapshot_id
        AND p.published_version=h.visible_version AND p.schema_sha256=h.schema_sha256
        AND p.exact_revision_scope_sha256=inputs.storage_scope
        AND encode(p.manifest_sha256,'hex')=inputs.manifest_sha
    FOR SHARE OF h,p;
    IF NOT FOUND THEN RAISE EXCEPTION 'Realtime merge base changed before the original commit'; END IF;

    -- V365 holds the original stream-incarnation lock through this decision.
    -- Ordinals include unrelated commits and rollbacks. Never subtract one.
    SELECT commit_fingerprint INTO NEW.realtime_merge_predecessor
    FROM write_commit_receipts
    WHERE tenant_id=NEW.tenant_id AND cdc_stream_id=NEW.cdc_stream_id
        AND cdc_source_epoch=NEW.cdc_source_epoch AND realtime_merge_base=inputs.membership
        AND cdc_commit_ordinal<NEW.cdc_commit_ordinal
    ORDER BY cdc_commit_ordinal DESC LIMIT 1;
    NEW.realtime_merge_base:=inputs.membership;
    NEW.realtime_merge_stages:=inputs.stages;
    NEW.realtime_merge_rows:=inputs.rows;
    NEW.realtime_merge_bytes:=inputs.bytes;
    RETURN NEW;
END;
$$;

-- Alphabetical trigger order places this after cdc_receipt_commit_gate.
CREATE TRIGGER seal_committed_realtime_merge_inputs
    BEFORE INSERT OR UPDATE OF state ON write_commit_receipts
    FOR EACH ROW WHEN (NEW.write_mode='CDC_EVENT_APPEND' AND NEW.state='COMMITTED')
    EXECUTE FUNCTION seal_committed_realtime_merge_inputs();
