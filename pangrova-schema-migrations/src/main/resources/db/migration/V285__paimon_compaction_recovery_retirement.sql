-- Format-owned terminal recovery proof for the ordinary execution retirement path.
-- COMPACT has no SQL query-state record or remote shuffle. Its independent Worker
-- issuance/drains and settled page evidence survive task-journal retention.
-- No journal or object is removed here; the existing execution retirement
-- transaction consumes the confirmed exact grant only after this decision.
CREATE FUNCTION confirm_paimon_compaction_recovery_drained(
    original_run UUID, successor_owner VARCHAR, successor_incarnation VARCHAR, successor_fence BIGINT)
RETURNS BOOLEAN LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM execution_anchor x WHERE x.execution_id=original_run::text
        AND (x.owner_id,x.owner_incarnation,x.fencing_token)
            =(successor_owner,successor_incarnation,successor_fence)
        AND x.recovery_drain_state IN (1,2)
        AND (x.coordinator_work_token IS NULL OR x.coordinator_work_exited)
        FOR UPDATE;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    IF NOT EXISTS (
        SELECT 1 FROM paimon_compaction_admissions a
        JOIN table_control_maintenance_run r ON r.run_id=a.run_id
        LEFT JOIN paimon_catalog_publications accepted ON accepted.fingerprint=a.fingerprint
        WHERE a.run_id=original_run AND r.details->>'compaction_execution'='WORKER'
          AND successor_fence>(r.details->>'compaction_execution_fence')::bigint
          AND ((r.state='SUCCEEDED' AND accepted.fingerprint IS NOT NULL
                AND paimon_compaction_terminal_matches(accepted,r)
                AND paimon_compaction_physical_completion(a))
               OR (r.state='SKIPPED' AND accepted.fingerprint IS NULL
                   AND paimon_compaction_no_rewrite_matches(a,r)))
    ) THEN RETURN FALSE; END IF;
    -- A generic query, pending write, retained scan or remote exchange cannot be
    -- retired through the compaction-only proof. Every existing task event must
    -- belong to an exact original durably settled Worker group.
    IF EXISTS(SELECT 1 FROM query_state_journal WHERE query_id=original_run::text)
       OR EXISTS(SELECT 1 FROM write_commit_journal WHERE query_id=original_run::text)
       OR EXISTS(SELECT 1 FROM managed_source_task_read_roots WHERE execution_id=original_run::text)
       OR EXISTS(SELECT 1 FROM shuffle.shuffle_query_scope WHERE query_id=original_run::text)
       OR EXISTS(SELECT 1 FROM task_state_journal j WHERE j.query_id=original_run::text
           AND NOT EXISTS(
               SELECT 1 FROM compaction_group_worker_issuances i
               JOIN compaction_group_attempts g USING(run_id,page_ordinal,group_ordinal)
               WHERE i.run_id=original_run AND i.task_id=j.task_id AND i.worker_id=j.worker_id
                 AND i.coordinator_id=j.coordinator_id AND i.coordinator_incarnation=j.owner_incarnation
                 AND i.coordinator_fencing_token=j.owner_fencing_token
                 AND i.coordinator_fencing_token<successor_fence
                 AND i.drained_at IS NOT NULL AND g.settled_at IS NOT NULL
                 AND (j.admission_seal IS NULL OR j.event_id=i.issuance_event_id))) THEN
        RETURN FALSE;
    END IF;
    UPDATE execution_anchor SET recovery_drain_state=2
        WHERE execution_id=original_run::text
          AND (owner_id,owner_incarnation,fencing_token)=(successor_owner,successor_incarnation,successor_fence)
          AND recovery_drain_state IN (1,2) AND expires_at>clock_timestamp();
    RETURN FOUND;
END $$;
