-- A one-shot preparation may commit before its acknowledgement reaches the
-- original live caller. Retain a unique invocation receipt alongside the
-- existing immutable start. A subsequent invocation must not reuse that start.
-- No change to the preparation admission, physical drain, or publication gates.
ALTER TABLE paimon_compaction_preparation_starts
    ADD COLUMN start_receipt_id UUID NOT NULL DEFAULT gen_random_uuid();
