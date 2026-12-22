-- The fenced task fact and its original canonical compaction request must
-- become durable together. An unbound issuance cannot be safely redispatched.
-- Preserve historical evidence and reject a preexisting incomplete handoff.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM compaction_group_attempts g
        JOIN task_state_journal t ON t.event_id=g.attempt_id
            AND t.query_id=g.run_id::text AND t.task_id='compact-' || g.attempt_id::text
        WHERE NOT EXISTS (SELECT 1 FROM compaction_group_worker_issuances i
                          WHERE i.issuance_event_id=t.event_id)
    ) THEN
        RAISE EXCEPTION 'Unbound compaction task issuance requires explicit reconciliation before migration';
    END IF;
END $$;

CREATE FUNCTION require_atomic_compaction_worker_enrollment() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM compaction_group_attempts g
        WHERE g.attempt_id=NEW.event_id AND g.run_id::text=NEW.query_id
            AND NEW.task_id='compact-' || g.attempt_id::text
    ) AND NOT EXISTS (
        SELECT 1 FROM compaction_group_worker_issuances i
        WHERE i.issuance_event_id=NEW.event_id AND i.run_id::text=NEW.query_id
            AND i.task_id=NEW.task_id
    ) THEN
        RAISE EXCEPTION 'Compaction task issuance and canonical request must commit together'
            USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;

-- Normal report and non-maintenance task rows do not enter the cross-domain check.
-- This runs at COMMIT, so the existing immediate association guard can still
-- verify the exact fenced journal row in the same transaction.
CREATE CONSTRAINT TRIGGER compaction_worker_enrollment_atomic
    AFTER INSERT ON task_state_journal
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
    WHEN (NEW.state='SCHEDULED' AND NEW.report_sequence=0
          AND NEW.task_id='compact-' || NEW.event_id::text)
    EXECUTE FUNCTION require_atomic_compaction_worker_enrollment();
