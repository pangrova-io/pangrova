-- A FILE readback result belongs to the original task's successful terminal event.
-- This is neither a table write receipt nor a permission to create a Stage child.
ALTER TABLE task_state_journal ADD COLUMN frozen_stage_read_bytes BIGINT;
ALTER TABLE task_state_journal ADD CONSTRAINT task_state_frozen_stage_read_bytes
    CHECK (frozen_stage_read_bytes IS NULL OR (
        frozen_stage_read_bytes >= 0 AND state = 'FINISHED' AND report_sequence = 2
        AND owner_incarnation IS NOT NULL AND owner_fencing_token IS NOT NULL
        AND worker_id IS NOT NULL AND admission_seal IS NULL
        AND physical_write_allocation IS NULL AND compaction_stage_output IS NULL
    ));
