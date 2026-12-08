-- Positive retirement for prepared CDC Worker executions only. CDC has its own
-- durable publication and checkpoint; no SQL query completion is synthesized.
-- The maintenance owner acknowledges offsets; this observer never advances them.
CREATE FUNCTION confirm_cdc_prepared_worker_recovery(
    execution VARCHAR, successor_owner VARCHAR, successor_incarnation VARCHAR, successor_token BIGINT)
RETURNS BOOLEAN LANGUAGE plpgsql AS $$
DECLARE
    original cdc_prepared_worker_execution%ROWTYPE;
    receipt write_commit_receipts%ROWTYPE;
    cohort_count BIGINT;
BEGIN
    PERFORM 1 FROM execution_anchor x WHERE x.execution_id=execution
        AND (x.owner_id,x.owner_incarnation,x.fencing_token)
            =(successor_owner,successor_incarnation,successor_token)
        AND x.recovery_drain_state IN (1,2) AND x.coordinator_work_token IS NULL
        AND x.expires_at>clock_timestamp()
        FOR UPDATE;
    IF NOT FOUND THEN RETURN FALSE; END IF;

    SELECT * INTO original FROM cdc_prepared_worker_execution p WHERE p.execution_id=execution
        ORDER BY p.task_id LIMIT 1;
    IF NOT FOUND OR original.original_token>=successor_token THEN RETURN FALSE; END IF;
    SELECT count(*) INTO cohort_count FROM cdc_prepared_worker_execution p WHERE p.execution_id=execution;
    IF cohort_count NOT BETWEEN 1 AND 8
        OR EXISTS (SELECT 1 FROM cdc_prepared_worker_execution p WHERE p.execution_id=execution
            AND (p.original_owner,p.original_incarnation,p.original_token,p.commit_fingerprint)
                IS DISTINCT FROM (original.original_owner,original.original_incarnation,
                                  original.original_token,original.commit_fingerprint))
        OR (SELECT count(*) FROM task_state_journal t WHERE t.query_id=execution)<>cohort_count
        OR EXISTS (SELECT 1 FROM task_state_journal t WHERE t.query_id=execution
            AND NOT EXISTS (
                SELECT 1 FROM cdc_prepared_worker_execution p WHERE p.execution_id=execution
                    AND t.task_id=p.task_id AND t.coordinator_id=p.original_owner
                    AND t.owner_incarnation=p.original_incarnation AND t.owner_fencing_token=p.original_token
                    AND t.admission_seal IS NOT NULL AND t.state='SCHEDULED'
                    AND t.canonical_drain_identity->>'attemptSha256'=p.attempt_sha256
                    AND t.canonical_drain_identity->>'remoteShuffle'='false'))
        OR EXISTS (SELECT 1 FROM query_state_journal WHERE query_id=execution)
        OR EXISTS (SELECT 1 FROM managed_source_task_read_roots WHERE execution_id=execution)
        OR EXISTS (SELECT 1 FROM materialization.retained_execution_enrollments WHERE execution_anchor=execution)
        OR EXISTS (SELECT 1 FROM materialization.reader_pins WHERE reader_kind='QUERY' AND reader_id=execution)
        OR EXISTS (SELECT 1 FROM write_commit_journal w WHERE w.query_id=execution
            AND (w.state<>'COMMITTED' OR w.commit_fingerprint<>original.commit_fingerprint
                 OR w.execution_fencing_token<>original.original_token)) THEN
        RETURN FALSE;
    END IF;

    -- CDC never owns remote shuffle. Preserve any separately installed scope.
    IF to_regclass('shuffle.shuffle_query_scope') IS NOT NULL THEN
        IF EXISTS (SELECT 1 FROM shuffle.shuffle_query_scope WHERE query_id=execution) THEN
            RETURN FALSE;
        END IF;
    END IF;
    IF to_regclass('shuffle.shuffle_cleanup_intent') IS NOT NULL THEN
        IF EXISTS (SELECT 1 FROM shuffle.shuffle_cleanup_intent WHERE query_id=execution) THEN
            RETURN FALSE;
        END IF;
    END IF;

    SELECT * INTO receipt FROM write_commit_receipts r WHERE r.query_id=execution
        AND r.commit_fingerprint=original.commit_fingerprint AND r.cdc_write AND NOT r.copy_write
        AND r.state='COMMITTED' AND r.cdc_source_provider IS NOT NULL AND r.cdc_source_incarnation IS NOT NULL
        AND r.cdc_offset_ranges IS NOT NULL AND jsonb_array_length(r.cdc_offset_ranges)>0;
    IF NOT FOUND THEN RETURN FALSE; END IF;

    -- Lock the same current checkpoint as the ordinary acknowledgement path.
    -- A later acknowledged offset is positive proof only within this exact
    -- immutable checkpoint/source incarnation. A removed checkpoint is not proof.
    PERFORM 1 FROM ingestion_stream_state s
        WHERE s.tenant_id=receipt.tenant_id AND s.stream_name=receipt.cdc_stream_id
        AND s.checkpoint_id=receipt.cdc_source_epoch AND s.source_provider=receipt.cdc_source_provider
        AND s.source_incarnation=receipt.cdc_source_incarnation
        AND s.source_format=receipt.cdc_event_time_evidence->>'sourceFormat'
        FOR SHARE;
    IF NOT FOUND OR EXISTS (
        SELECT 1 FROM jsonb_array_elements(receipt.cdc_offset_ranges) AS part(value)
        WHERE NOT EXISTS (
            SELECT 1 FROM ingestion_stream_offsets o WHERE o.stream_name=receipt.cdc_stream_id
                AND o.topic=part.value->>'topic' AND o.partition_id=(part.value->>'partition')::integer
                AND o.initial_position->>'checkpointId'=receipt.cdc_source_epoch
                AND o.initial_position->>'provider'=receipt.cdc_source_provider
                AND o.committed_offset>=(part.value->>'endOffset')::bigint)
    ) THEN RETURN FALSE; END IF;

    UPDATE execution_anchor SET recovery_drain_state=2 WHERE execution_id=execution
        AND (owner_id,owner_incarnation,fencing_token)=(successor_owner,successor_incarnation,successor_token)
        AND recovery_drain_state IN (1,2) AND expires_at>clock_timestamp();
    RETURN FOUND;
END $$;
