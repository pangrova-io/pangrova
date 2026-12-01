-- Bounded recovery of durable public snapshot read receipts after coordinator loss.
-- Only the existing whole-query retirement proof can transition a read to DRAINED.
CREATE INDEX idx_training_dataset_snapshot_read_recovery
    ON training_dataset_read_leases(updated_at, read_id)
    WHERE read_purpose='PUBLIC' AND read_strategy='SNAPSHOT' AND state<>'DRAINED';
