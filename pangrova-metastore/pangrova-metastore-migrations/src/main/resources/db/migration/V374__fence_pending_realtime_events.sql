-- Native may have changed a shard before V370 can seal its ACK. Pin that
-- interval on the original receipt, independently of stream or checkpoint.
ALTER TABLE write_commit_receipts ADD COLUMN realtime_pending_base TEXT,
    ADD CONSTRAINT realtime_pending_base_shape CHECK (realtime_pending_base IS NULL OR
        (cdc_write AND write_mode IS NOT DISTINCT FROM 'CDC_EVENT_APPEND'
         AND state='PENDING' AND realtime_pending_base ~ '^[0-9a-f]{64}$'));
CREATE INDEX pending_realtime_by_base ON write_commit_receipts(realtime_pending_base)
    WHERE realtime_pending_base IS NOT NULL;

CREATE FUNCTION lock_pending_realtime_base(execution TEXT, tenant TEXT, catalog TEXT, target TEXT,
        snapshot BIGINT) RETURNS TEXT LANGUAGE plpgsql AS $$
DECLARE
    inputs RECORD;
BEGIN
    -- A typed empty control has no original event slots. For data, never
    -- discard a slot just because its owner or original issuance is missing.
    SELECT count(*) AS stages,
        min(i.physical_write_allocation->'realtimeEventExtent'->>'acceptedMembership') AS membership,
        min(i.physical_write_allocation->'realtimeEventExtent'->>'acceptedManifestSha256') AS manifest_sha,
        min(s.catalog_incarnation) AS incarnation, min(s.table_root) AS root, min(s.storage_scope) AS scope,
        count(DISTINCT ROW(s.control_table_id,s.catalog_incarnation,s.table_root,s.storage_scope,
            i.physical_write_allocation->'realtimeEventExtent'->>'acceptedMembership',
            i.physical_write_allocation->'realtimeEventExtent'->>'acceptedManifestSha256')) AS identities,
        bool_and((s.tenant_id=tenant AND s.catalog_name=catalog AND s.schema_name||'.'||s.table_name=target
            AND s.state='VERIFIED' AND o.worker_realtime_event AND i.query_id=execution
            AND encode(sha256(i.admission_seal),'hex')=s.fingerprint
            AND (i.physical_write_allocation->>'baseSnapshotId')::bigint=snapshot) IS TRUE) AS exact
    INTO inputs
    FROM write_commit_reserved_objects s
    LEFT JOIN iceberg_object_owners o ON o.fingerprint=s.fingerprint
    LEFT JOIN physical_write_issuance_inventory i ON i.event_id=o.worker_write_issuance_event
    WHERE s.execution_id=execution AND s.realtime_event_slot IS NOT NULL;
    IF inputs.stages=0 THEN RETURN NULL; END IF;
    IF inputs.exact IS NOT TRUE OR inputs.identities<>1 THEN
        RAISE EXCEPTION 'Pending realtime event requires one exact original base';
    END IF;
    PERFORM 1 FROM managed_source_publications p JOIN managed_source_heads h
        USING(catalog_name,catalog_incarnation,tenant_id,schema_name,table_name,table_id,generation,dataset_uri)
    WHERE p.fingerprint=inputs.membership AND p.state='ACCEPTED'
        AND p.tenant_id=tenant AND p.catalog_name=catalog AND p.catalog_incarnation=inputs.incarnation
        AND p.dataset_uri=inputs.root AND p.schema_name||'.'||p.table_name=target
        AND h.visible_version=snapshot AND p.published_version=h.visible_version
        AND p.schema_sha256=h.schema_sha256 AND p.exact_revision_scope_sha256=inputs.scope
        AND encode(p.manifest_sha256,'hex')=inputs.manifest_sha
    FOR SHARE OF h,p;
    IF NOT FOUND THEN RAISE EXCEPTION 'Pending realtime event base is no longer current'; END IF;
    RETURN inputs.membership;
END $$;

CREATE FUNCTION pin_pending_realtime_base() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.state='PENDING' THEN
            NEW.realtime_pending_base:=lock_pending_realtime_base(NEW.query_id,NEW.tenant_id,
                NEW.catalog_name,NEW.table_name,NEW.base_snapshot_id);
        END IF;
    ELSE
        -- V370 seals the committed membership before this trigger runs.
        IF NEW.state='COMMITTED' AND OLD.realtime_pending_base IS DISTINCT FROM NEW.realtime_merge_base THEN
            RAISE EXCEPTION 'Realtime commit differs from its pending base';
        END IF;
        NEW.realtime_pending_base:=NULL;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER verify_pending_realtime_base BEFORE INSERT OR UPDATE OF state ON write_commit_receipts
    FOR EACH ROW WHEN (NEW.write_mode='CDC_EVENT_APPEND') EXECUTE FUNCTION pin_pending_realtime_base();

CREATE FUNCTION verify_realtime_publication_claim() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    membership TEXT;
BEGIN
    membership:=lock_pending_realtime_base(NEW.query_id,NEW.tenant_id,NEW.catalog_name,
        NEW.table_name,NEW.base_snapshot_id);
    IF NOT EXISTS(SELECT 1 FROM write_commit_receipts c
            WHERE c.query_id=NEW.query_id AND c.commit_fingerprint=NEW.commit_fingerprint
            AND c.state='PENDING' AND c.realtime_pending_base IS NOT DISTINCT FROM membership) THEN
        RAISE EXCEPTION 'Realtime publication requires its original pending base';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER verify_realtime_publication_claim BEFORE UPDATE OF publication_started ON write_commit_journal
    FOR EACH ROW WHEN (NEW.write_mode='CDC_EVENT_APPEND' AND NEW.state='PENDING' AND NEW.publication_started)
    EXECUTE FUNCTION verify_realtime_publication_claim();

-- V373 has already locked the exact head FOR UPDATE before either check.
-- This separate statement sees admissions that completed while it waited.
-- Never lock pending journal rows here: their owners acquire the head last.
CREATE FUNCTION require_drained_realtime_base(membership TEXT) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS(SELECT 1 FROM write_commit_receipts WHERE realtime_pending_base=membership) THEN
        RAISE EXCEPTION 'Realtime merge cannot supersede a pending event on the same base';
    END IF;
END $$;

CREATE FUNCTION verify_realtime_merge_drain() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    membership TEXT;
BEGIN
    SELECT p.inherited_membership INTO membership FROM managed_source_publications p
    JOIN managed_realtime_merge_plans m USING(fingerprint) WHERE p.fingerprint=NEW.fingerprint;
    IF FOUND THEN PERFORM require_drained_realtime_base(membership); END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER verify_realtime_merge_plan_drain AFTER INSERT ON managed_realtime_merge_plans
    FOR EACH ROW EXECUTE FUNCTION verify_realtime_merge_drain();
CREATE TRIGGER verify_realtime_merge_acceptance_drain AFTER UPDATE OF state ON managed_source_publications
    FOR EACH ROW WHEN (NEW.state='ACCEPTED' AND OLD.state<>'ACCEPTED' AND NEW.base_version=2)
    EXECUTE FUNCTION verify_realtime_merge_drain();
