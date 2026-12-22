-- The hot path adds only the inventory on the already fenced scheduled row.
ALTER TABLE task_state_journal ADD COLUMN physical_write_allocation JSONB,
    ADD CONSTRAINT physical_write_requires_issuance CHECK (physical_write_allocation IS NULL
        OR (admission_seal IS NOT NULL AND state = 'SCHEDULED' AND jsonb_typeof(physical_write_allocation) = 'object'
            AND physical_write_allocation ?& ARRAY['tenantId','provider','catalogName','catalogIncarnation',
                'catalogRevision','targetTable','outputHandleSha256','baseSnapshotId','writeId','generation',
                'objectLocation','allocationSha256']
            AND physical_write_allocation - ARRAY['tenantId','provider','catalogName','catalogIncarnation',
                'catalogRevision','targetTable','outputHandleSha256','baseSnapshotId','writeId','generation',
                'objectLocation','allocationSha256'] = '{}'::jsonb));

CREATE UNIQUE INDEX live_physical_write_attempt ON task_state_journal (query_id, task_id)
    WHERE physical_write_allocation IS NOT NULL;

-- Query history can retire before the storage provider can settle an unreported PUT.
CREATE TABLE retired_physical_write_issuance (
    event_id UUID PRIMARY KEY,
    query_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    worker_id TEXT NOT NULL,
    coordinator_id TEXT NOT NULL,
    owner_incarnation TEXT NOT NULL,
    owner_fencing_token BIGINT NOT NULL,
    admission_seal BYTEA NOT NULL,
    physical_write_allocation JSONB NOT NULL,
    recovery_drain_receipt BYTEA,
    UNIQUE (query_id, task_id)
);

CREATE FUNCTION archive_physical_write_issuance() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO retired_physical_write_issuance
        (event_id, query_id, task_id, worker_id, coordinator_id, owner_incarnation, owner_fencing_token,
         admission_seal, physical_write_allocation, recovery_drain_receipt)
    VALUES (OLD.event_id, OLD.query_id, OLD.task_id, OLD.worker_id, OLD.coordinator_id,
        OLD.owner_incarnation, OLD.owner_fencing_token, OLD.admission_seal,
        OLD.physical_write_allocation, OLD.recovery_drain_receipt);
    RETURN OLD;
END;
$$;
CREATE TRIGGER archive_physical_write_at_retirement AFTER DELETE ON task_state_journal
    FOR EACH ROW WHEN (OLD.physical_write_allocation IS NOT NULL) EXECUTE FUNCTION archive_physical_write_issuance();

CREATE FUNCTION reject_retired_physical_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM retired_physical_write_issuance
               WHERE event_id = NEW.event_id OR (query_id = NEW.query_id AND task_id = NEW.task_id)) THEN
        RAISE EXCEPTION 'Physical write attempt has already retired';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER check_physical_attempt_history AFTER INSERT ON task_state_journal
    FOR EACH ROW WHEN (NEW.physical_write_allocation IS NOT NULL) EXECUTE FUNCTION reject_retired_physical_attempt();

CREATE FUNCTION reject_physical_issuance_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Physical write issuance remains immutable pending storage and catalog evidence';
END;
$$;
CREATE TRIGGER preserve_live_physical_issuance
    BEFORE UPDATE OF event_id, query_id, task_id, worker_id, coordinator_id, owner_incarnation,
        owner_fencing_token, admission_seal, physical_write_allocation ON task_state_journal
    FOR EACH ROW WHEN (OLD.physical_write_allocation IS NOT NULL OR NEW.physical_write_allocation IS NOT NULL)
    EXECUTE FUNCTION reject_physical_issuance_mutation();
CREATE TRIGGER preserve_retired_physical_issuance BEFORE UPDATE OR DELETE ON retired_physical_write_issuance
    FOR EACH ROW EXECUTE FUNCTION reject_physical_issuance_mutation();
CREATE TRIGGER preserve_retired_physical_inventory BEFORE TRUNCATE ON retired_physical_write_issuance
    FOR EACH STATEMENT EXECUTE FUNCTION reject_physical_issuance_mutation();

CREATE FUNCTION require_no_physical_issuance_for_truncate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM task_state_journal WHERE physical_write_allocation IS NOT NULL) THEN
        RAISE EXCEPTION 'Truncation would discard physical write issuance';
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER preserve_live_physical_inventory BEFORE TRUNCATE ON task_state_journal
    FOR EACH STATEMENT EXECUTE FUNCTION require_no_physical_issuance_for_truncate();

-- Explicit operator inventory. A row proves allocation, independently of whether a PUT finished.
CREATE VIEW physical_write_issuance_inventory AS
    SELECT event_id, query_id, task_id, worker_id, coordinator_id, owner_incarnation, owner_fencing_token,
           admission_seal, physical_write_allocation, recovery_drain_receipt, FALSE AS retired
    FROM task_state_journal WHERE physical_write_allocation IS NOT NULL
    UNION ALL
    SELECT event_id, query_id, task_id, worker_id, coordinator_id, owner_incarnation, owner_fencing_token,
           admission_seal, physical_write_allocation, recovery_drain_receipt, TRUE AS retired
    FROM retired_physical_write_issuance;
