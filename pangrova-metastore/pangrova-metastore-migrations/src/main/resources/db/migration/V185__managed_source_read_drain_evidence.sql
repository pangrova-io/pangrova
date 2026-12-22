-- Exact positive reader roots must not lose their original network issuance before
-- physical drain. Do not infer missing/legacy joins from task or anchor retention.
CREATE VIEW managed_source_task_drain_evidence AS
SELECT r.issuance_event_id,r.execution_id,r.task_id,r.owner_fencing_token,r.drained_at,
       CASE WHEN t.event_id IS NULL THEN 'MISSING_ISSUANCE'::TEXT
            WHEN (t.query_id=r.execution_id AND t.task_id=r.task_id
                AND t.owner_incarnation=r.owner_incarnation AND t.owner_fencing_token=r.owner_fencing_token
                AND t.admission_seal IS NOT NULL
                AND t.managed_source_reads @> jsonb_build_object('attemptSha256',r.attempt_sha256,
                    'memberships',jsonb_build_array(jsonb_build_object('fingerprint',r.fingerprint))))
                IS NOT TRUE THEN 'MISMATCHED_ISSUANCE'::TEXT
            WHEN t.recovery_drain_receipt IS NOT NULL THEN 'RECEIPT_RECORDED'::TEXT
            ELSE 'PENDING_RECEIPT'::TEXT END AS issuance_state
FROM managed_source_task_read_roots r
LEFT JOIN task_state_journal t ON t.event_id=r.issuance_event_id
WHERE r.execution_drained_at IS NULL;

CREATE FUNCTION protect_managed_source_task_issuance() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM managed_source_task_read_roots r
        WHERE r.issuance_event_id=OLD.event_id AND r.drained_at IS NULL) THEN
        RAISE EXCEPTION 'Managed source issuance remains required for exact physical drain';
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER preserve_managed_source_task_issuance_delete BEFORE DELETE ON task_state_journal
    FOR EACH ROW EXECUTE FUNCTION protect_managed_source_task_issuance();
CREATE TRIGGER preserve_managed_source_task_issuance_identity BEFORE UPDATE OF
    id,event_id,query_id,task_id,worker_id,state,stage_id,report_sequence,timestamp_ms,coordinator_id,epoch,
    worker_host,worker_http_port,owner_incarnation,owner_fencing_token,admission_seal,
    physical_write_allocation,managed_source_reads ON task_state_journal
    FOR EACH ROW EXECUTE FUNCTION protect_managed_source_task_issuance();

CREATE FUNCTION require_drained_managed_source_issuance_for_truncate() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM managed_source_task_read_roots r
        JOIN task_state_journal t ON t.event_id=r.issuance_event_id WHERE r.drained_at IS NULL) THEN
        RAISE EXCEPTION 'Truncation would discard undrained managed source issuance';
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER preserve_managed_source_task_issuance_truncate BEFORE TRUNCATE ON task_state_journal
    FOR EACH STATEMENT EXECUTE FUNCTION require_drained_managed_source_issuance_for_truncate();

-- The existing local join and recovered drain transactions are the only qualified
-- producers. Freeze identity, first drain evidence and irreversible retirement.
-- Historical unclassified evidence stays unchanged; there is no inferred backfill.
CREATE FUNCTION protect_managed_source_task_read_root() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.drained_at IS NOT NULL OR NEW.execution_drained_at IS NOT NULL THEN
            RAISE EXCEPTION 'New managed source reader must begin held';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP<>'UPDATE' THEN
        RAISE EXCEPTION 'Managed source reader evidence is irreversible';
    END IF;
    IF ROW(OLD.issuance_event_id,OLD.execution_id,OLD.task_id,OLD.owner_incarnation,
           OLD.owner_fencing_token,OLD.attempt_sha256,OLD.fingerprint,OLD.retained_at)
       IS DISTINCT FROM
       ROW(NEW.issuance_event_id,NEW.execution_id,NEW.task_id,NEW.owner_incarnation,
           NEW.owner_fencing_token,NEW.attempt_sha256,NEW.fingerprint,NEW.retained_at)
       OR (OLD.drained_at IS NOT NULL AND ROW(OLD.drained_at,OLD.drain_receipt_sha256)
           IS DISTINCT FROM ROW(NEW.drained_at,NEW.drain_receipt_sha256))
       OR (OLD.execution_drained_at IS NOT NULL
           AND OLD.execution_drained_at IS DISTINCT FROM NEW.execution_drained_at)
       OR (OLD.drained_at IS NULL AND NEW.execution_drained_at IS NOT NULL) THEN
        RAISE EXCEPTION 'Managed source reader identity or irreversible drain evidence differs';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER protect_managed_source_task_read_root BEFORE INSERT OR UPDATE OR DELETE
    ON managed_source_task_read_roots FOR EACH ROW EXECUTE FUNCTION protect_managed_source_task_read_root();
CREATE TRIGGER protect_managed_source_task_read_root_truncate BEFORE TRUNCATE
    ON managed_source_task_read_roots FOR EACH STATEMENT EXECUTE FUNCTION protect_managed_source_task_read_root();

-- Validate the exact V170 association before projecting the already-validated
-- recovery callback to the positive root ledger. A mismatched pre-upgrade
-- journal is a durable hold, not renewed evidence of physical exit.
CREATE OR REPLACE FUNCTION retain_recovered_source_task_drain() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.recovery_drain_receipt IS NULL AND NEW.recovery_drain_receipt IS NOT NULL THEN
        IF EXISTS (SELECT 1 FROM managed_source_task_drain_evidence e
            WHERE e.issuance_event_id=NEW.event_id
              AND (e.drained_at IS NULL OR e.issuance_state='MISMATCHED_ISSUANCE')
              AND e.issuance_state IS DISTINCT FROM 'RECEIPT_RECORDED') THEN
            RAISE EXCEPTION 'Recovered task drain differs from retained source issuance';
        END IF;
        UPDATE managed_source_task_read_roots SET drained_at=CURRENT_TIMESTAMP,
            drain_receipt_sha256=encode(sha256(NEW.recovery_drain_receipt),'hex')
        WHERE issuance_event_id=NEW.event_id AND drained_at IS NULL;
    END IF;
    RETURN NEW;
END;
$$;
