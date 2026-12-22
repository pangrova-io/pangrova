-- A bounded, capability-free proposal on the existing authenticated query admission.
-- The original output may be admitted after the exact compute publication and Native exits are confirmed.
ALTER TABLE query_state_journal ADD COLUMN original_adaptive_compute_layout BYTEA;
ALTER TABLE query_state_journal ADD COLUMN original_adaptive_shuffle_intent BYTEA;
ALTER TABLE query_state_journal
    ADD CONSTRAINT chk_original_adaptive_compute_layout CHECK (
        original_adaptive_compute_layout IS NULL OR
        (state = 'QUEUED' AND live_read_checkpoint IS NOT NULL
         AND (original_result_read_intent IS NULL OR original_adaptive_shuffle_intent IS NOT NULL)
         AND octet_length(original_adaptive_compute_layout) BETWEEN 1 AND 65536));

-- The prepared physical grant proof is still capability-free; publication uses the existing Shuffle ledger.
ALTER TABLE query_state_journal ADD CONSTRAINT chk_original_adaptive_shuffle_intent CHECK (
    original_adaptive_shuffle_intent IS NULL OR
    (original_adaptive_compute_layout IS NOT NULL
     AND octet_length(original_adaptive_shuffle_intent) BETWEEN 1 AND 65536));
