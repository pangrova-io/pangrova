-- Keep the capability-free recovery checkpoint on its original keyed admission.
-- A checkpoint is descriptive evidence, not an execution or storage grant.
ALTER TABLE query_state_journal ADD COLUMN live_read_checkpoint BYTEA;
ALTER TABLE query_state_journal
    ADD CONSTRAINT chk_query_live_read_checkpoint CHECK (
        live_read_checkpoint IS NULL OR
        (state = 'QUEUED' AND idempotency_key_digest IS NOT NULL
         AND octet_length(live_read_checkpoint) BETWEEN 1 AND 65536));

-- Keyed by original producer stage and epoch; registration and publication are immutable slots.
ALTER TABLE query_state_journal ADD COLUMN live_read_shuffle_evidence JSONB;
ALTER TABLE query_state_journal
    ADD CONSTRAINT chk_query_live_read_shuffle CHECK (
        live_read_shuffle_evidence IS NULL OR
        (live_read_checkpoint IS NOT NULL AND jsonb_typeof(live_read_shuffle_evidence) = 'object'
         AND octet_length(live_read_shuffle_evidence::text) <= 262144));

-- One capability-free pregrant slot on the same original admission, never a second task ledger.
ALTER TABLE query_state_journal ADD COLUMN original_result_read_intent BYTEA;
ALTER TABLE query_state_journal
    ADD CONSTRAINT chk_original_result_read_intent CHECK (
        original_result_read_intent IS NULL OR
        (live_read_checkpoint IS NOT NULL
         AND octet_length(original_result_read_intent) BETWEEN 1 AND 65536));
