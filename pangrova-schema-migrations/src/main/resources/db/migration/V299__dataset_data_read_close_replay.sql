-- Reopen durable data read close intents after an ordinary cancellation retry or restart.
-- Only the existing independent drain authorities can retire these leases.
CREATE INDEX idx_training_dataset_data_read_closing_key
    ON training_dataset_read_leases (tenant_id COLLATE "C", read_id COLLATE "C")
    WHERE read_purpose IN ('PUBLIC','MATERIALIZED_QUALIFICATION') AND state='CLOSING';
