-- Expiration changes only a data read's durable close intent, never its physical drain.
-- Metadata-only qualification has its independent whole-query lifecycle.
CREATE INDEX idx_training_dataset_data_read_expiry
    ON training_dataset_read_leases(expires_at, read_id)
    WHERE read_purpose IN ('PUBLIC','MATERIALIZED_QUALIFICATION')
        AND state IN ('PREPARING','ACTIVE');
