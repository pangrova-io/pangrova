-- No-op retained Paimon compaction is a distinct immutable terminal receipt.
-- It requires the original settled empty SDK plan and writes no successor.
-- V254/V257 success and preparation predicates remain unchanged.
CREATE FUNCTION paimon_compaction_no_rewrite_matches(a paimon_compaction_admissions,
    terminal table_control_maintenance_run) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS (
        SELECT 1 FROM paimon_catalog_owners o
        JOIN paimon_catalog_publications parent ON parent.fingerprint=(a).parent_fingerprint
        JOIN paimon_catalog_heads h ON h.table_uuid=parent.table_uuid AND h.branch=parent.branch
        JOIN compaction_pages p ON p.run_id=(a).run_id AND p.page_ordinal=0
        WHERE o.fingerprint=(a).fingerprint AND o.compaction_fingerprint=(a).fingerprint
          AND (terminal).run_id=(a).run_id AND (terminal).state='SKIPPED'
          AND (terminal).operation IN ('COMPACT','OPTIMIZE')
          AND (terminal).actor=(a).actor AND (terminal).version_before=(a).version_before
          AND (terminal).version_after=(a).version_before
          AND (terminal).finished_at IS NOT NULL AND (terminal).finished_at>=(terminal).started_at
          AND (terminal).details->>'reason'='NO_ELIGIBLE_COMPACTION'
          AND (terminal).details->>'maintenance_tenant'=h.tenant_id
          AND (terminal).details->>'lease_holder'=(a).lease_holder
          AND (terminal).details->>'lease_epoch'=(a).lease_epoch::text
          AND (terminal).details->>'paimon_no_rewrite'=(a).fingerprint
          AND (terminal).details->>'paimon_no_rewrite_plan'=p.plan_fingerprint
          AND p.group_count=0 AND p.settled_at IS NOT NULL AND p.cursor_token='<start>'
          AND p.issued_at<=p.settled_at AND p.settled_at<=(terminal).finished_at
          AND p.page_content->'groups'='[]'::jsonb AND p.page_content->'next'='null'::jsonb
          AND p.page_content->'cursor'->'token'='null'::jsonb
          AND p.page_content->'cursor'->>'ordinal'='0'
          AND p.page_content->'cursor'->'plan'->>'fingerprint'=p.plan_fingerprint
          AND p.page_content->'cursor'->'plan'->'run'->>'runId'=(a).run_id::text
          AND p.page_content->'cursor'->'plan'->'run'->>'tableId'=(terminal).table_id::text
          AND p.page_content->'cursor'->'plan'->'run'->>'holder'=(a).lease_holder
          AND p.page_content->'cursor'->'plan'->'run'->>'epoch'=(a).lease_epoch::text
          AND p.page_content->'cursor'->'plan'->'run'->>'versionBefore'=(a).version_before
          AND p.page_content->'cursor'->'plan'->'table'->>'format'='PAIMON'
          AND p.page_content->'cursor'->'plan'->'table'->>'formatTableUuid'=h.table_uuid::text
          AND p.page_content->'cursor'->'plan'->'table'->>'location'=h.table_root
          AND p.page_content->'cursor'->'plan'->'table'->>'schemaFingerprint'=h.schema_fingerprint
          AND p.page_content->'cursor'->'plan'->'source'->>'format'='PAIMON'
          AND p.page_content->'cursor'->'plan'->'source'->>'token'=(a).version_before
          AND NOT EXISTS(SELECT 1 FROM compaction_pages extra
              WHERE extra.run_id=(a).run_id AND extra.page_ordinal<>0)
          AND NOT EXISTS(SELECT 1 FROM compaction_group_attempts g WHERE g.run_id=(a).run_id)
          AND NOT EXISTS(SELECT 1 FROM paimon_compaction_stage_executions s WHERE s.fingerprint=(a).fingerprint)
          AND NOT EXISTS(SELECT 1 FROM paimon_compaction_preparation_starts s WHERE s.fingerprint=(a).fingerprint)
          AND NOT EXISTS(SELECT 1 FROM paimon_reserved_append_objects s WHERE s.fingerprint=(a).fingerprint)
          AND NOT EXISTS(SELECT 1 FROM paimon_catalog_preparations s WHERE s.fingerprint=(a).fingerprint)
          AND NOT EXISTS(SELECT 1 FROM paimon_catalog_publications s WHERE s.fingerprint=(a).fingerprint))
$$;

CREATE FUNCTION guard_paimon_compaction_no_rewrite() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE admission paimon_compaction_admissions%ROWTYPE;
    expiry TIMESTAMPTZ;
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.details ? 'paimon_no_rewrite' THEN
            RAISE EXCEPTION 'Paimon no-rewrite cannot be inserted as an already finished run';
        END IF;
        RETURN NEW;
    END IF;
    IF OLD.details ? 'paimon_no_rewrite' THEN
        RAISE EXCEPTION 'Paimon original no-rewrite terminal receipt is immutable';
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    IF NOT (NEW.details ? 'paimon_no_rewrite') THEN RETURN NEW; END IF;
    SELECT a.* INTO admission FROM paimon_compaction_admissions a WHERE a.run_id=NEW.run_id;
    IF NOT FOUND OR OLD.state<>'RUNNING'
        OR ROW(OLD.run_id,OLD.table_id,OLD.operation,OLD.mode,OLD.version_before,OLD.actor,OLD.started_at)
            IS DISTINCT FROM ROW(NEW.run_id,NEW.table_id,NEW.operation,NEW.mode,NEW.version_before,NEW.actor,NEW.started_at)
        OR NOT (OLD.details <@ NEW.details) OR NOT paimon_compaction_no_rewrite_matches(admission,NEW) THEN
        RAISE EXCEPTION 'Paimon no-rewrite terminal requires its exact settled empty original plan';
    END IF;
    SELECT l.expires_at INTO expiry
        FROM paimon_catalog_publications parent
        JOIN paimon_catalog_heads h ON h.table_uuid=parent.table_uuid AND h.branch=parent.branch
        JOIN table_control_registry t ON t.table_id=NEW.table_id
        JOIN table_control_name_reservation n ON n.table_id=t.table_id
        JOIN distributed_lease l ON l.lease_key='table-maintenance:'||NEW.table_id::text
        WHERE parent.fingerprint=admission.parent_fingerprint
          AND h.reference_revision=parent.reference_revision AND h.snapshot_id=parent.snapshot_id
          AND t.state='ACTIVE' AND t.ownership_mode='MANAGED' AND t.format='PAIMON'
          AND t.format_table_uuid=h.table_uuid::text AND t.format_location=h.table_root
          AND t.catalog_incarnation_id=h.catalog_incarnation AND t.catalog_revision=h.catalog_revision
          AND (t.catalog_name,t.schema_name,t.table_name)=(h.catalog_name,h.schema_name,h.table_name)
          AND (n.catalog_name,n.schema_name,n.table_name)=(h.catalog_name,h.schema_name,h.table_name)
          AND l.holder_id=admission.lease_holder AND l.epoch=admission.lease_epoch
        FOR SHARE OF h,t,n,l;
    IF NOT FOUND OR expiry<=clock_timestamp() THEN
        RAISE EXCEPTION 'Paimon no-rewrite requires its current original head and lease';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER paimon_compaction_no_rewrite_terminal BEFORE INSERT OR UPDATE OR DELETE
    ON table_control_maintenance_run FOR EACH ROW EXECUTE FUNCTION guard_paimon_compaction_no_rewrite();

-- Preserve the no-op proof after its terminal decision, including accidental
-- insertions that would otherwise alter the already settled empty inventory.
CREATE FUNCTION guard_paimon_compaction_no_rewrite_inventory() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE no_rewrite BOOLEAN;
BEGIN
    SELECT r.details ? 'paimon_no_rewrite' INTO no_rewrite
        FROM table_control_maintenance_run r WHERE r.run_id=NEW.run_id FOR SHARE OF r;
    IF no_rewrite THEN
        RAISE EXCEPTION 'Paimon no-rewrite terminal inventory is immutable';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER paimon_compaction_no_rewrite_pages BEFORE INSERT ON compaction_pages
    FOR EACH ROW EXECUTE FUNCTION guard_paimon_compaction_no_rewrite_inventory();
CREATE TRIGGER paimon_compaction_no_rewrite_groups BEFORE INSERT ON compaction_group_attempts
    FOR EACH ROW EXECUTE FUNCTION guard_paimon_compaction_no_rewrite_inventory();
