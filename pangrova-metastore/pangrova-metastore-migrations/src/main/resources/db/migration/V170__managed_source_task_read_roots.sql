-- Exact dispatched task roots survive journal retention independently of execution-anchor expiry.
-- This is read admission evidence, not a source retirement or physical object deletion permission.
ALTER TABLE task_state_journal ADD COLUMN managed_source_reads JSONB;
CREATE TABLE managed_source_task_read_roots (
    issuance_event_id UUID NOT NULL,
    execution_id TEXT NOT NULL, task_id TEXT NOT NULL,
    owner_incarnation TEXT NOT NULL, owner_fencing_token BIGINT NOT NULL CHECK(owner_fencing_token>0),
    attempt_sha256 TEXT NOT NULL CHECK(attempt_sha256 ~ '^[0-9a-f]{64}$'),
    fingerprint TEXT NOT NULL REFERENCES managed_source_publications(fingerprint),
    retained_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    drained_at TIMESTAMPTZ,
    drain_receipt_sha256 TEXT,
    execution_drained_at TIMESTAMPTZ,
    PRIMARY KEY(issuance_event_id,fingerprint),
    CHECK((drained_at IS NULL AND drain_receipt_sha256 IS NULL)
       OR (drained_at IS NOT NULL AND drain_receipt_sha256 ~ '^[0-9a-f]{64}$')),
    CHECK(execution_drained_at IS NULL OR drained_at IS NOT NULL)
);
-- Individual task exit does not release data while the execution can still issue participants.
CREATE INDEX managed_source_task_read_active ON managed_source_task_read_roots(fingerprint)
    WHERE execution_drained_at IS NULL;
CREATE INDEX managed_source_task_read_attempt ON managed_source_task_read_roots(execution_id,task_id);

-- The existing recovered-task drain transaction has already validated exact predecessor
-- admission and joined physical exit. Do not infer a drain from journal retention or anchor expiry.
CREATE FUNCTION retain_recovered_source_task_drain() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.recovery_drain_receipt IS NULL AND NEW.recovery_drain_receipt IS NOT NULL THEN
        UPDATE managed_source_task_read_roots SET drained_at=CURRENT_TIMESTAMP,
            drain_receipt_sha256=encode(sha256(NEW.recovery_drain_receipt),'hex')
        WHERE issuance_event_id=NEW.event_id AND drained_at IS NULL;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER managed_source_recovered_task_drain AFTER UPDATE OF recovery_drain_receipt ON task_state_journal
    FOR EACH ROW EXECUTE FUNCTION retain_recovered_source_task_drain();
