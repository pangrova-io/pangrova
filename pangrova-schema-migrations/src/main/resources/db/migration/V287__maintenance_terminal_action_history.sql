-- A maintenance cooldown depends on the newest completed attempt for its action,
-- not on its position in the recent global history or on an unfinished attempt.
-- Each requested operation can seek a single row without loading its full receipt.
CREATE INDEX idx_maintenance_terminal_action
    ON table_control_maintenance_run (table_id, operation, finished_at DESC, run_id DESC)
    WHERE state <> 'RUNNING' AND finished_at IS NOT NULL;
