-- Retire only the exact original read roles after positive V230 allocation-only
-- drain, even when a physical candidate remains quarantined. No candidate
-- settlement, collection authorization, history rewrite or physical data deletion.
CREATE OR REPLACE FUNCTION materialization.require_retained_release_ready(p_attempt UUID)
RETURNS materialization.retained_read_holds LANGUAGE plpgsql AS $$
DECLARE
    attempt materialization.attempts%ROWTYPE;
    original materialization.retained_read_holds%ROWTYPE;
    enrolled materialization.retained_execution_enrollments%ROWTYPE;
    drained materialization.retained_execution_drain_receipts%ROWTYPE;
    allocation materialization.retained_read_holds%ROWTYPE;
BEGIN
    SELECT * INTO attempt FROM materialization.attempts a WHERE a.attempt_id=p_attempt FOR UPDATE;
    IF NOT FOUND OR attempt.state NOT IN ('PUBLISHED','FAILED','ABANDONED','SUPERSEDED','QUARANTINED')
        OR attempt.refresh_kind NOT IN ('FULL','INCREMENTAL_AFFECTED_KEY','INCREMENTAL_PARTITION_REPLACE','INCREMENTAL_APPEND_ONLY') THEN
        RAISE EXCEPTION 'retained release requires a settled original attempt';
    END IF;
    SELECT * INTO original FROM materialization.retained_read_holds h
        WHERE h.attempt_id=p_attempt AND h.role=CASE WHEN attempt.refresh_kind='FULL' THEN 'TARGET' ELSE 'BASE_PHYSICAL' END;
    IF NOT FOUND OR original.base_generation_id IS DISTINCT FROM attempt.base_generation_id
        OR original.execution_anchor IS DISTINCT FROM attempt.execution_anchor
        OR (attempt.refresh_kind IN ('INCREMENTAL_AFFECTED_KEY','INCREMENTAL_PARTITION_REPLACE','INCREMENTAL_APPEND_ONLY') AND NOT EXISTS (
            SELECT 1 FROM materialization.generations g WHERE g.generation_id=original.base_generation_id
                AND g.producing_attempt_id=original.base_producing_attempt_id FOR UPDATE))
        OR (SELECT count(*) FROM materialization.retained_read_holds h
            WHERE h.attempt_id=p_attempt AND h.state='HELD')
            <> (CASE WHEN attempt.refresh_kind='FULL' THEN 1 ELSE 3 END) THEN
        RAISE EXCEPTION 'retained release requires all original positively held inputs and original base when applicable';
    END IF;
    SELECT * INTO enrolled FROM materialization.retained_execution_enrollments e WHERE e.attempt_id=p_attempt;
    SELECT * INTO drained FROM materialization.retained_execution_drain_receipts d WHERE d.attempt_id=p_attempt;
    IF NOT FOUND OR drained.coordinator_work_token<>original.execution_fencing_token
        OR EXISTS (SELECT 1 FROM execution_anchor a WHERE a.execution_id=original.execution_anchor)
        OR EXISTS (SELECT 1 FROM write_commit_journal j WHERE j.query_id=original.execution_anchor
                   AND j.state='PENDING') THEN
        RAISE EXCEPTION 'retained release requires exact positive retirement and resolved publication';
    END IF;
    IF drained.scope_kind='ALLOCATION_ONLY' THEN
        SELECT * INTO allocation FROM materialization.allocation_only_original(p_attempt);
        IF attempt.state NOT IN ('FAILED','ABANDONED','SUPERSEDED','QUARANTINED')
            OR allocation.attempt_id IS NULL OR drained.task_count<>0
            OR (allocation.execution_anchor,allocation.owner_id,allocation.owner_incarnation,
                allocation.execution_fencing_token,allocation.control_epoch)
                IS DISTINCT FROM (original.execution_anchor,original.owner_id,original.owner_incarnation,
                    original.execution_fencing_token,original.control_epoch) THEN
            RAISE EXCEPTION 'allocation-only release requires original positively held nonpublished allocation and positive drain';
        END IF;
        -- A positively drained pre-admission allocation can release only its
        -- original read roles; it does not settle or collect the candidate.
        IF attempt.state='QUARANTINED' AND NOT EXISTS (
            SELECT 1 FROM materialization.generations g
            JOIN materialization.write_capabilities c ON c.generation_id=g.generation_id
                AND c.attempt_id=attempt.attempt_id
            WHERE g.producing_attempt_id=attempt.attempt_id AND g.state='QUARANTINED'
                AND g.published_at IS NULL AND g.base_generation_id IS NOT DISTINCT FROM attempt.base_generation_id
                AND (g.tenant_id,g.object_name,g.incarnation_id,g.definition_revision,
                    g.physical_catalog,g.physical_schema,g.physical_table,g.refresh_kind,g.source_vector_hash)
                    = (attempt.tenant_id,attempt.object_name,attempt.incarnation_id,attempt.definition_revision,
                        attempt.candidate_catalog,attempt.candidate_schema,attempt.candidate_table,
                        attempt.refresh_kind,attempt.source_vector_hash)
                FOR UPDATE OF g) THEN
            RAISE EXCEPTION 'quarantined allocation release requires the original quarantined candidate generation';
        END IF;
    ELSIF attempt.state='QUARANTINED' THEN
        RAISE EXCEPTION 'quarantined retained release requires its original allocation-only drain';
    ELSIF enrolled.attempt_id IS NULL
        OR (enrolled.execution_anchor,enrolled.owner_id,enrolled.owner_incarnation,
            enrolled.owner_fencing_token,enrolled.control_epoch)
            IS DISTINCT FROM (original.execution_anchor,original.owner_id,original.owner_incarnation,
                original.execution_fencing_token,original.control_epoch) THEN
        RAISE EXCEPTION 'retained release requires original admitted enrollment';
    END IF;
    IF original.base_generation_id IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM materialization.retained_read_release_completions c
                   WHERE c.attempt_id=p_attempt) AND NOT EXISTS (
        SELECT 1 FROM materialization.reader_pins p WHERE p.generation_id=original.base_generation_id
            AND p.reader_kind='REFRESH_ATTEMPT' AND p.reader_id=p_attempt::text
            AND p.owner='materialization-attempt:' || p_attempt::text
            AND p.expires_at='infinity'::timestamptz FOR UPDATE) THEN
        RAISE EXCEPTION 'retained release requires the original protected base reader';
    END IF;
    RETURN original;
END $$;
