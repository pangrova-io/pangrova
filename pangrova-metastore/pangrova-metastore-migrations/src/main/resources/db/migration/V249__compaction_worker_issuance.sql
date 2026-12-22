-- Connect an admitted maintenance group to the existing physical task journal.
-- The legacy worker_holder/worker_epoch columns are the maintenance lease owner,
-- not Worker process identity. Never infer a physical Worker from those columns.
CREATE TABLE compaction_group_worker_issuances (
    run_id UUID NOT NULL,
    page_ordinal BIGINT NOT NULL,
    group_ordinal BIGINT NOT NULL,
    issuance_event_id UUID NOT NULL UNIQUE,
    task_id VARCHAR(64) NOT NULL,
    worker_id VARCHAR(64) NOT NULL,
    worker_admission_domain VARCHAR(36) NOT NULL,
    worker_incarnation VARCHAR(36) NOT NULL,
    coordinator_id VARCHAR(128) NOT NULL,
    coordinator_incarnation VARCHAR(64) NOT NULL,
    coordinator_fencing_token BIGINT NOT NULL CHECK (coordinator_fencing_token > 0),
    seal_sha256 CHAR(64) NOT NULL CHECK (seal_sha256 ~ '^[0-9a-f]{64}$'),
    attempt_sha256 CHAR(64) NOT NULL CHECK (attempt_sha256 ~ '^[0-9a-f]{64}$'),
    canonical_request BYTEA NOT NULL CHECK (octet_length(canonical_request) BETWEEN 1 AND 65536),
    enrolled_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    drained_at TIMESTAMPTZ,
    drain_kind VARCHAR(16) CHECK (drain_kind IN ('LOCAL','RECOVERED')),
    drain_receipt BYTEA CHECK (octet_length(drain_receipt) BETWEEN 1 AND 65536),
    PRIMARY KEY (run_id,page_ordinal,group_ordinal),
    FOREIGN KEY (run_id,page_ordinal,group_ordinal)
        REFERENCES compaction_group_attempts(run_id,page_ordinal,group_ordinal),
    UNIQUE (run_id,task_id),
    CHECK ((drained_at IS NULL AND drain_kind IS NULL AND drain_receipt IS NULL)
        OR (drained_at IS NOT NULL AND drain_kind IS NOT NULL AND drain_receipt IS NOT NULL
            AND drained_at >= enrolled_at))
);

-- The binding is a durable projection of one actual issuance, not a task
-- lifecycle or a separate publication authority. Preserve its first drain.
CREATE FUNCTION guard_compaction_worker_issuance() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.drained_at IS NOT NULL OR NOT EXISTS (
            SELECT 1 FROM table_control_maintenance_run r
            JOIN compaction_group_attempts g ON g.run_id=r.run_id
            WHERE (g.run_id,g.page_ordinal,g.group_ordinal)=(NEW.run_id,NEW.page_ordinal,NEW.group_ordinal)
                AND r.state='RUNNING' AND r.operation='COMPACT' AND g.settled_at IS NULL
                AND NEW.issuance_event_id=g.attempt_id AND NEW.task_id='compact-' || g.attempt_id::text)
            OR NOT EXISTS (
            SELECT 1 FROM task_state_journal t WHERE t.event_id=NEW.issuance_event_id
              AND (t.query_id,t.task_id,t.worker_id,t.coordinator_id,t.owner_incarnation,t.owner_fencing_token,
                   encode(sha256(t.admission_seal),'hex'),t.canonical_drain_identity->>'attemptSha256')
                = (NEW.run_id::text,NEW.task_id,NEW.worker_id,NEW.coordinator_id,NEW.coordinator_incarnation,
                   NEW.coordinator_fencing_token,NEW.seal_sha256::text,NEW.attempt_sha256::text)
              AND t.state='SCHEDULED' AND t.report_sequence=0
              AND t.canonical_drain_identity->>'remoteShuffle'='false'
              AND t.recovery_drain_receipt IS NULL) THEN
            RAISE EXCEPTION 'Compaction binding requires the exact original undrained task issuance';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP<>'UPDATE' OR OLD.drained_at IS NOT NULL
        OR ROW(OLD.run_id,OLD.page_ordinal,OLD.group_ordinal,OLD.issuance_event_id,OLD.task_id,OLD.worker_id,
               OLD.worker_admission_domain,OLD.worker_incarnation,OLD.coordinator_id,OLD.coordinator_incarnation,
               OLD.coordinator_fencing_token,OLD.seal_sha256,OLD.attempt_sha256,OLD.canonical_request,OLD.enrolled_at)
            IS DISTINCT FROM
           ROW(NEW.run_id,NEW.page_ordinal,NEW.group_ordinal,NEW.issuance_event_id,NEW.task_id,NEW.worker_id,
               NEW.worker_admission_domain,NEW.worker_incarnation,NEW.coordinator_id,NEW.coordinator_incarnation,
               NEW.coordinator_fencing_token,NEW.seal_sha256,NEW.attempt_sha256,NEW.canonical_request,NEW.enrolled_at)
        OR NEW.drained_at IS NULL THEN
        RAISE EXCEPTION 'Compaction physical issuance and first drain evidence are immutable';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER compaction_worker_issuance_immutable BEFORE INSERT OR UPDATE OR DELETE
    ON compaction_group_worker_issuances FOR EACH ROW EXECUTE FUNCTION guard_compaction_worker_issuance();
CREATE TRIGGER compaction_worker_issuance_no_truncate BEFORE TRUNCATE
    ON compaction_group_worker_issuances FOR EACH STATEMENT EXECUTE FUNCTION reject_write_commit_journal_truncate();

CREATE FUNCTION protect_compaction_task_issuance() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM compaction_group_worker_issuances i WHERE i.issuance_event_id=OLD.event_id
              AND (TG_OP<>'DELETE' OR i.drained_at IS NULL OR EXISTS (
                  SELECT 1 FROM compaction_group_attempts g WHERE g.attempt_id=i.issuance_event_id
                      AND g.run_id=i.run_id AND g.settled_at IS NULL)))
       OR EXISTS (
           SELECT 1 FROM compaction_group_attempts g
           WHERE g.attempt_id=OLD.event_id AND g.run_id::text=OLD.query_id
              AND OLD.task_id='compact-' || g.attempt_id::text
              AND NOT EXISTS (SELECT 1 FROM compaction_group_worker_issuances i
                              WHERE i.issuance_event_id=OLD.event_id)) THEN
        RAISE EXCEPTION 'Original compaction journal issuance remains required until positive drain';
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER compaction_task_issuance_delete BEFORE DELETE ON task_state_journal
    FOR EACH ROW EXECUTE FUNCTION protect_compaction_task_issuance();
CREATE TRIGGER compaction_task_issuance_identity BEFORE UPDATE OF
    id,event_id,query_id,task_id,worker_id,state,stage_id,report_sequence,timestamp_ms,coordinator_id,epoch,
    worker_host,worker_http_port,owner_incarnation,owner_fencing_token,admission_seal,physical_write_allocation,
    managed_source_reads,canonical_drain_identity ON task_state_journal
    FOR EACH ROW EXECUTE FUNCTION protect_compaction_task_issuance();
CREATE FUNCTION protect_compaction_task_truncate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM compaction_group_worker_issuances i
                JOIN compaction_group_attempts g USING(run_id,page_ordinal,group_ordinal)
                WHERE i.drained_at IS NULL OR g.settled_at IS NULL)
       OR EXISTS (SELECT 1 FROM compaction_group_attempts g JOIN task_state_journal t
                  ON t.event_id=g.attempt_id AND t.query_id=g.run_id::text
                  AND t.task_id='compact-' || g.attempt_id::text
                  WHERE NOT EXISTS (SELECT 1 FROM compaction_group_worker_issuances i
                                    WHERE i.issuance_event_id=t.event_id)) THEN
        RAISE EXCEPTION 'Truncation would discard undrained compaction issuance';
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER compaction_task_issuance_truncate BEFORE TRUNCATE ON task_state_journal
    FOR EACH STATEMENT EXECUTE FUNCTION protect_compaction_task_truncate();

-- Stage output is retained on the sole task journal's successful terminal event.
-- The stage receipt and original canonical report are an immutable projection of a
-- bounded, already validated report. They never authorize physical exit or publication.
ALTER TABLE task_state_journal ADD COLUMN compaction_stage_output JSONB CHECK (
    compaction_stage_output IS NULL OR
    (state='FINISHED' AND report_sequence>0 AND admission_seal IS NULL
     AND jsonb_typeof(compaction_stage_output)='object'
     AND compaction_stage_output ?& ARRAY['issuanceEventId','outputInventorySha256','receiptReference',
                                          'outputFiles','outputBytes','canonicalReport']
     AND length(compaction_stage_output->>'canonicalReport') BETWEEN 1 AND 90000));
CREATE UNIQUE INDEX compaction_task_stage_output_unique
    ON task_state_journal(query_id,task_id) WHERE compaction_stage_output IS NOT NULL;
CREATE FUNCTION guard_compaction_stage_output() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.compaction_stage_output IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM task_state_journal t WHERE t.event_id=NEW.event_id
                AND t.compaction_stage_output=NEW.compaction_stage_output)
            AND NOT EXISTS (
            SELECT 1 FROM compaction_group_worker_issuances i
            JOIN compaction_group_attempts g USING(run_id,page_ordinal,group_ordinal)
            WHERE g.settled_at IS NULL
                AND (i.run_id::text,i.task_id,i.worker_id,i.coordinator_id,i.coordinator_incarnation,
                     i.coordinator_fencing_token,i.issuance_event_id::text)
                  = (NEW.query_id,NEW.task_id,NEW.worker_id,NEW.coordinator_id,NEW.owner_incarnation,
                     NEW.owner_fencing_token,NEW.compaction_stage_output->>'issuanceEventId')) THEN
            RAISE EXCEPTION 'Stage output must belong to the original bound compaction task';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP='UPDATE' THEN
        IF OLD.compaction_stage_output IS NOT NULL OR NEW.compaction_stage_output IS NOT NULL THEN
            RAISE EXCEPTION 'The original compaction terminal event is immutable';
        END IF;
        RETURN NEW;
    END IF;
    IF OLD.compaction_stage_output IS NOT NULL AND EXISTS (
        SELECT 1 FROM compaction_group_attempts g
        WHERE g.attempt_id::text=OLD.compaction_stage_output->>'issuanceEventId'
            AND g.run_id::text=OLD.query_id AND g.settled_at IS NULL) THEN
        RAISE EXCEPTION 'Unsettled compaction output remains required in the task journal';
    END IF;
    RETURN OLD;
END $$;
CREATE TRIGGER compaction_stage_output_insert BEFORE INSERT ON task_state_journal
    FOR EACH ROW EXECUTE FUNCTION guard_compaction_stage_output();
CREATE TRIGGER compaction_stage_output_update BEFORE UPDATE OF compaction_stage_output,
    id,event_id,query_id,task_id,worker_id,state,stage_id,report_sequence,timestamp_ms,coordinator_id,epoch,
    worker_host,worker_http_port,owner_incarnation,owner_fencing_token,admission_seal,physical_write_allocation,
    managed_source_reads,canonical_drain_identity ON task_state_journal
    FOR EACH ROW EXECUTE FUNCTION guard_compaction_stage_output();
CREATE TRIGGER compaction_stage_output_delete BEFORE DELETE ON task_state_journal
    FOR EACH ROW EXECUTE FUNCTION guard_compaction_stage_output();

-- Invoke only from the existing checked journal drain paths. Ordinary
-- non-compaction execution is unaffected. A staged inventory is not a drain.
CREATE FUNCTION record_compaction_task_drain(
    p_execution TEXT,p_task TEXT,p_incarnation TEXT,p_token BIGINT,p_attempt_sha TEXT,
    p_receipt BYTEA,p_kind TEXT) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    root compaction_group_worker_issuances%ROWTYPE;
BEGIN
    -- Other task kinds may have non-UUID execution identifiers.
    IF p_execution IS NULL OR p_execution !~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' THEN
        RETURN;
    END IF;
    SELECT * INTO root FROM compaction_group_worker_issuances i
        WHERE i.run_id=p_execution::uuid AND i.task_id=p_task FOR UPDATE;
    IF NOT FOUND THEN RETURN; END IF;
    IF (p_incarnation,p_token,p_attempt_sha) IS DISTINCT FROM
        (root.coordinator_incarnation,root.coordinator_fencing_token,root.attempt_sha256::text)
        OR p_receipt IS NULL OR octet_length(p_receipt) NOT BETWEEN 1 AND 65536
        OR p_kind IS NULL OR p_kind NOT IN ('LOCAL','RECOVERED') THEN
        RAISE EXCEPTION 'Compaction drain differs from its original issuance';
    END IF;
    IF root.drained_at IS NOT NULL THEN RETURN; END IF;
    IF NOT EXISTS (SELECT 1 FROM task_state_journal t WHERE t.event_id=root.issuance_event_id
        AND (t.query_id,t.task_id,t.worker_id,t.coordinator_id,t.owner_incarnation,t.owner_fencing_token,
             encode(sha256(t.admission_seal),'hex'),t.canonical_drain_identity->>'attemptSha256')
            = (p_execution,p_task,root.worker_id,root.coordinator_id,p_incarnation,p_token,
               root.seal_sha256::text,p_attempt_sha)) THEN
        RAISE EXCEPTION 'Original compaction task journal issuance is missing or changed';
    END IF;
    UPDATE compaction_group_worker_issuances
        SET drained_at=GREATEST(clock_timestamp(),root.enrolled_at),drain_kind=p_kind,drain_receipt=p_receipt
        WHERE issuance_event_id=root.issuance_event_id;
END $$;
CREATE FUNCTION capture_recovered_compaction_task_drain() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.recovery_drain_receipt IS NULL AND NEW.recovery_drain_receipt IS NOT NULL
        AND EXISTS (SELECT 1 FROM compaction_group_worker_issuances i WHERE i.issuance_event_id=NEW.event_id) THEN
        PERFORM record_compaction_task_drain(NEW.query_id,NEW.task_id,NEW.owner_incarnation,
            NEW.owner_fencing_token,NEW.canonical_drain_identity->>'attemptSha256',
            NEW.recovery_drain_receipt,'RECOVERED');
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER compaction_task_recovered_drain AFTER UPDATE OF recovery_drain_receipt ON task_state_journal
    FOR EACH ROW EXECUTE FUNCTION capture_recovered_compaction_task_drain();

-- Enrolled pages must not settle from the old local receipt path until all
-- physical group owners in that page have independently drained.
CREATE FUNCTION require_compaction_page_worker_drains() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.settled_at IS NOT NULL AND EXISTS (
        SELECT 1 FROM compaction_group_worker_issuances i
        WHERE i.run_id=NEW.run_id AND i.page_ordinal=NEW.page_ordinal
        UNION ALL
        SELECT 1 FROM compaction_group_attempts g JOIN task_state_journal t
          ON t.event_id=g.attempt_id AND t.query_id=g.run_id::text
          AND t.task_id='compact-' || g.attempt_id::text
        WHERE g.run_id=NEW.run_id AND g.page_ordinal=NEW.page_ordinal)
       AND EXISTS (
        SELECT 1 FROM compaction_group_attempts g LEFT JOIN compaction_group_worker_issuances i
            USING (run_id,page_ordinal,group_ordinal)
        WHERE g.run_id=NEW.run_id AND g.page_ordinal=NEW.page_ordinal
            AND (i.drained_at IS NULL OR NOT EXISTS (
                SELECT 1 FROM task_state_journal t
                WHERE t.query_id=i.run_id::text AND t.task_id=i.task_id
                    AND t.compaction_stage_output->>'issuanceEventId'=i.issuance_event_id::text
                    AND (t.compaction_stage_output->>'receiptReference',
                         t.compaction_stage_output->>'outputInventorySha256',
                         (t.compaction_stage_output->>'outputFiles')::integer,
                         (t.compaction_stage_output->>'outputBytes')::bigint)
                     = (g.receipt_reference,g.output_inventory_sha256::text,g.output_file_count,g.output_bytes)))) THEN
        RAISE EXCEPTION 'Distributed compaction page requires exact staged output and every original Worker drain';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER compaction_page_worker_drain BEFORE UPDATE OF settled_at ON compaction_pages
    FOR EACH ROW EXECUTE FUNCTION require_compaction_page_worker_drains();
