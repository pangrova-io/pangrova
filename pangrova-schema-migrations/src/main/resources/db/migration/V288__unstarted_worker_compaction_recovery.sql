-- A durable metadata page is not a physical Worker issuance. This decision may
-- close an abandoned original only when every dispatch and physical ownership
-- authority has no evidence of work. It does not delete objects or plan evidence.
-- Callers lock the exact maintenance run and original lease before this read.
CREATE INDEX paimon_compaction_stage_fingerprint ON paimon_compaction_stage_executions(fingerprint);

CREATE FUNCTION unstarted_worker_compaction_evidence(original_run UUID)
RETURNS BOOLEAN LANGUAGE plpgsql STABLE AS $$
BEGIN
    IF NOT (SELECT NOT EXISTS(SELECT 1 FROM compaction_group_worker_issuances WHERE run_id=original_run)
      AND NOT EXISTS(SELECT 1 FROM compaction_pages WHERE run_id=original_run AND settled_at IS NOT NULL)
      AND NOT EXISTS(SELECT 1 FROM compaction_group_attempts WHERE run_id=original_run
          AND (settled_at IS NOT NULL OR receipt_reference IS NOT NULL OR output_inventory_sha256 IS NOT NULL
               OR output_file_count IS NOT NULL OR output_bytes IS NOT NULL))
      AND NOT EXISTS(SELECT 1 FROM task_state_journal WHERE query_id=original_run::text)
      AND NOT EXISTS(SELECT 1 FROM query_state_journal WHERE query_id=original_run::text)
      AND NOT EXISTS(SELECT 1 FROM write_commit_journal WHERE query_id=original_run::text)
      AND NOT EXISTS(SELECT 1 FROM write_commit_receipts WHERE query_id=original_run::text)
      AND NOT EXISTS(SELECT 1 FROM managed_source_task_read_roots WHERE execution_id=original_run::text)
      AND NOT EXISTS(SELECT 1 FROM query_evidence_retention WHERE execution_id=original_run::text)
      AND NOT EXISTS(SELECT 1 FROM materialization.reader_pins
                     WHERE reader_kind='QUERY' AND reader_id=original_run::text)
      AND NOT EXISTS(
          SELECT 1 FROM iceberg_compaction_admissions a
          WHERE a.run_id=original_run AND (
              EXISTS(SELECT 1 FROM write_commit_reserved_objects r WHERE r.fingerprint=a.fingerprint)
              OR EXISTS(SELECT 1 FROM iceberg_catalog_publications p WHERE p.fingerprint=a.fingerprint)))
      AND NOT EXISTS(
          SELECT 1 FROM paimon_compaction_admissions a
          WHERE a.run_id=original_run AND (
              EXISTS(SELECT 1 FROM paimon_compaction_stage_executions s WHERE s.fingerprint=a.fingerprint)
              OR EXISTS(SELECT 1 FROM paimon_reserved_append_objects o WHERE o.fingerprint=a.fingerprint)
              OR EXISTS(SELECT 1 FROM paimon_compaction_preparation_starts s WHERE s.fingerprint=a.fingerprint)
              OR EXISTS(SELECT 1 FROM paimon_catalog_preparations p WHERE p.fingerprint=a.fingerprint)
              OR EXISTS(SELECT 1 FROM paimon_catalog_membership_seals s WHERE s.fingerprint=a.fingerprint)
              OR EXISTS(SELECT 1 FROM paimon_catalog_publications p WHERE p.fingerprint=a.fingerprint)))) THEN
        RETURN FALSE;
    END IF;
    -- Compaction never uses remote shuffle. If its optional shared schema exists,
    -- preserve any independently retained evidence instead of taking ownership.
    IF to_regclass('shuffle.shuffle_query_scope') IS NOT NULL THEN
        IF EXISTS(SELECT 1 FROM shuffle.shuffle_query_scope WHERE query_id=original_run::text) THEN
            RETURN FALSE;
        END IF;
    END IF;
    IF to_regclass('shuffle.shuffle_cleanup_intent') IS NOT NULL THEN
        IF EXISTS(SELECT 1 FROM shuffle.shuffle_cleanup_intent WHERE query_id=original_run::text) THEN
            RETURN FALSE;
        END IF;
    END IF;
    RETURN TRUE;
END $$;

-- A real successor can finish this exact no-dispatch lifecycle before retiring
-- its query ownership. It must not use the decision when any physical group,
-- retained proposal, independent SQL/write/read or shuffle evidence exists.
-- Worker enrollment locks the run first too. The Java caller holds the existing
-- execution identity advisory lock; no new lock namespace or authority is created.
CREATE FUNCTION confirm_unstarted_worker_compaction_drained(
    original_run UUID, successor_owner VARCHAR, successor_incarnation VARCHAR, successor_fence BIGINT)
RETURNS BOOLEAN LANGUAGE plpgsql AS $$
DECLARE
    original table_control_maintenance_run%ROWTYPE;
    decision_at TIMESTAMPTZ;
    disposition TEXT;
BEGIN
    SELECT * INTO original FROM table_control_maintenance_run r
        WHERE r.run_id=original_run AND r.operation IN ('COMPACT','OPTIMIZE')
          AND r.details->>'compaction_execution'='WORKER'
          AND btrim(COALESCE(r.details->>'lease_holder',''))<>''
          AND r.details->>'lease_epoch' ~ '^[1-9][0-9]*$'
          AND r.details->>'compaction_execution_fence' ~ '^[1-9][0-9]*$'
          AND ((r.state='RUNNING' AND NOT r.details ? 'compaction_recovery') OR (r.state='FAILED'
              AND r.details->>'compaction_recovery' IN ('RETIRED_BEFORE_FIRST_PAGE','RETIRED_BEFORE_FIRST_WORKER')))
        FOR UPDATE;
    IF NOT FOUND OR successor_fence<=(original.details->>'compaction_execution_fence')::numeric THEN
        RETURN FALSE;
    END IF;

    PERFORM 1 FROM execution_anchor x WHERE x.execution_id=original_run::text
        AND (x.owner_id,x.owner_incarnation,x.fencing_token)
            =(successor_owner,successor_incarnation,successor_fence)
        AND x.recovery_drain_state IN (1,2)
        AND (x.coordinator_work_token IS NULL OR x.coordinator_work_exited)
        FOR UPDATE;
    IF NOT FOUND THEN RETURN FALSE; END IF;

    PERFORM 1 FROM distributed_lease l WHERE l.lease_key='table-maintenance:'||original.table_id::text
        FOR UPDATE;
    IF EXISTS(SELECT 1 FROM distributed_lease l
        WHERE l.lease_key='table-maintenance:'||original.table_id::text
          AND l.holder_id=original.details->>'lease_holder'
          AND l.epoch::text=original.details->>'lease_epoch' AND l.expires_at>clock_timestamp())
        OR NOT unstarted_worker_compaction_evidence(original_run) THEN
        RETURN FALSE;
    END IF;

    decision_at:=clock_timestamp();
    IF decision_at<original.started_at THEN RETURN FALSE; END IF;
    UPDATE execution_anchor SET recovery_drain_state=2
        WHERE execution_id=original_run::text
          AND (owner_id,owner_incarnation,fencing_token)=(successor_owner,successor_incarnation,successor_fence)
          AND recovery_drain_state IN (1,2) AND expires_at>decision_at;
    IF NOT FOUND THEN RETURN FALSE; END IF;

    IF original.state='RUNNING' THEN
        disposition:=CASE WHEN EXISTS(SELECT 1 FROM compaction_pages WHERE run_id=original_run)
            THEN 'RETIRED_BEFORE_FIRST_WORKER' ELSE 'RETIRED_BEFORE_FIRST_PAGE' END;
        UPDATE table_control_maintenance_run SET state='FAILED',version_after='',
            details=details||jsonb_build_object('compaction_recovery',disposition),finished_at=decision_at
            WHERE run_id=original_run AND state='RUNNING';
        IF NOT FOUND THEN RAISE EXCEPTION 'Original unstarted compaction changed during retirement'; END IF;
    END IF;
    RETURN TRUE;
END $$;
