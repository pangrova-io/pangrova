-- Positive execution drain for the private V203 retained-input cohort.
-- Legacy plans, task rows and retired anchors are never enrolled retrospectively.
ALTER TABLE task_state_journal ADD COLUMN canonical_drain_identity JSONB,
    ADD CONSTRAINT task_canonical_drain_identity CHECK (canonical_drain_identity IS NULL OR
        (admission_seal IS NOT NULL AND jsonb_typeof(canonical_drain_identity) = 'object'
         AND canonical_drain_identity ?& ARRAY['attemptSha256','remoteShuffle']
         AND canonical_drain_identity - ARRAY['attemptSha256','remoteShuffle'] = '{}'::jsonb
         AND jsonb_typeof(canonical_drain_identity->'attemptSha256') = 'string'
         AND canonical_drain_identity->>'attemptSha256' ~ '^[0-9a-f]{64}$'
         AND jsonb_typeof(canonical_drain_identity->'remoteShuffle') = 'boolean'));

CREATE TABLE materialization.retained_execution_enrollments (
    attempt_id UUID PRIMARY KEY REFERENCES materialization.attempt_plan_admissions (attempt_id),
    execution_anchor VARCHAR(128) NOT NULL UNIQUE,
    owner_id VARCHAR(128) NOT NULL,
    owner_incarnation VARCHAR(64) NOT NULL,
    owner_fencing_token BIGINT NOT NULL CHECK (owner_fencing_token > 0),
    control_epoch BIGINT NOT NULL CHECK (control_epoch > 0),
    read_scope_sha256 CHAR(64) NOT NULL CHECK (read_scope_sha256 ~ '^[0-9a-f]{64}$'),
    strategy_plan_sha256 CHAR(64) NOT NULL CHECK (strategy_plan_sha256 ~ '^[0-9a-f]{64}$'),
    enrolled_at TIMESTAMPTZ(6) NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE materialization.retained_execution_tasks (
    issuance_event_id UUID PRIMARY KEY,
    attempt_id UUID NOT NULL REFERENCES materialization.retained_execution_enrollments (attempt_id),
    task_id VARCHAR(64) NOT NULL,
    worker_id VARCHAR(64) NOT NULL,
    seal_sha256 CHAR(64) NOT NULL CHECK (seal_sha256 ~ '^[0-9a-f]{64}$'),
    attempt_sha256 CHAR(64) NOT NULL CHECK (attempt_sha256 ~ '^[0-9a-f]{64}$'),
    remote_shuffle BOOLEAN NOT NULL,
    issued_at TIMESTAMPTZ(6) NOT NULL DEFAULT clock_timestamp(),
    drained_at TIMESTAMPTZ(6),
    drain_kind VARCHAR(16) CHECK (drain_kind IN ('LOCAL', 'RECOVERED')),
    receipt BYTEA CHECK (octet_length(receipt) BETWEEN 1 AND 65536),
    receipt_sha256 CHAR(64) GENERATED ALWAYS AS (encode(sha256(receipt), 'hex')) STORED,
    UNIQUE (attempt_id, task_id),
    CHECK ((drained_at IS NULL AND drain_kind IS NULL AND receipt IS NULL)
        OR (drained_at IS NOT NULL AND drain_kind IS NOT NULL AND receipt IS NOT NULL
            AND drained_at >= issued_at))
);
CREATE INDEX materialization_retained_execution_tasks_pending
    ON materialization.retained_execution_tasks (attempt_id) WHERE drained_at IS NULL;

CREATE TABLE materialization.retained_execution_terminals (
    attempt_id UUID PRIMARY KEY REFERENCES materialization.retained_execution_enrollments (attempt_id),
    event_id UUID NOT NULL UNIQUE,
    coordinator_id VARCHAR(128) NOT NULL,
    coordinator_incarnation VARCHAR(64) NOT NULL,
    fencing_token BIGINT NOT NULL CHECK (fencing_token > 0),
    terminal_state VARCHAR(16) NOT NULL CHECK (terminal_state IN ('FINISHED','FAILED','CANCELLED')),
    terminal_outcome JSONB NOT NULL,
    recorded_at TIMESTAMPTZ(6) NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (attempt_id,event_id)
);
CREATE TABLE materialization.retained_execution_drain_receipts (
    attempt_id UUID PRIMARY KEY REFERENCES materialization.retained_execution_enrollments (attempt_id),
    terminal_event_id UUID NOT NULL,
    retirement_owner VARCHAR(128) NOT NULL,
    retirement_incarnation VARCHAR(64) NOT NULL,
    retirement_fencing_token BIGINT NOT NULL CHECK (retirement_fencing_token > 0),
    retirement_kind VARCHAR(16) NOT NULL CHECK (retirement_kind IN ('LOCAL','RECOVERED')),
    coordinator_work_token BIGINT NOT NULL CHECK (coordinator_work_token > 0),
    task_count BIGINT NOT NULL CHECK (task_count >= 0),
    remote_revocation_generation BIGINT CHECK (remote_revocation_generation > 0),
    remote_converged_at TIMESTAMPTZ(6),
    retired_at TIMESTAMPTZ(6) NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (attempt_id,terminal_event_id)
        REFERENCES materialization.retained_execution_terminals (attempt_id,event_id),
    CHECK ((remote_revocation_generation IS NULL) = (remote_converged_at IS NULL))
);
CREATE TRIGGER materialization_retained_execution_enrollment_immutable BEFORE UPDATE OR DELETE
    ON materialization.retained_execution_enrollments FOR EACH ROW
    EXECUTE FUNCTION materialization.reject_append_only_mutation();
CREATE TRIGGER materialization_retained_execution_terminal_immutable BEFORE UPDATE OR DELETE
    ON materialization.retained_execution_terminals FOR EACH ROW
    EXECUTE FUNCTION materialization.reject_append_only_mutation();
CREATE TRIGGER materialization_retained_execution_receipt_immutable BEFORE UPDATE OR DELETE
    ON materialization.retained_execution_drain_receipts FOR EACH ROW
    EXECUTE FUNCTION materialization.reject_append_only_mutation();
CREATE TRIGGER materialization_retained_execution_enrollment_truncate BEFORE TRUNCATE
    ON materialization.retained_execution_enrollments FOR EACH STATEMENT
    EXECUTE FUNCTION materialization.reject_append_only_mutation();
CREATE TRIGGER materialization_retained_execution_terminal_truncate BEFORE TRUNCATE
    ON materialization.retained_execution_terminals FOR EACH STATEMENT
    EXECUTE FUNCTION materialization.reject_append_only_mutation();
CREATE TRIGGER materialization_retained_execution_receipt_truncate BEFORE TRUNCATE
    ON materialization.retained_execution_drain_receipts FOR EACH STATEMENT
    EXECUTE FUNCTION materialization.reject_append_only_mutation();
CREATE TRIGGER materialization_retained_execution_task_truncate BEFORE TRUNCATE
    ON materialization.retained_execution_tasks FOR EACH STATEMENT
    EXECUTE FUNCTION materialization.reject_append_only_mutation();

CREATE FUNCTION materialization.enroll_retained_execution()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    anchor execution_anchor%ROWTYPE;
    attempt materialization.attempts%ROWTYPE;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM materialization.retained_read_holds h WHERE h.attempt_id=NEW.attempt_id) THEN
        RETURN NEW;
    END IF;
    -- Upgrade the existing owner lock before checking the original issuance history.
    -- Any task or terminal transaction holding the old SHARE lock must finish first.
    SELECT * INTO anchor FROM execution_anchor WHERE execution_id=NEW.execution_anchor FOR UPDATE;
    SELECT * INTO attempt FROM materialization.attempts a WHERE a.attempt_id=NEW.attempt_id FOR UPDATE;
    IF NEW.affected_membership_sha256 IS NULL OR attempt.refresh_kind<>'INCREMENTAL_AFFECTED_KEY'
        OR anchor.recovery_drain_state<>0 OR anchor.coordinator_work_token IS DISTINCT FROM NEW.execution_fencing_token
        OR anchor.coordinator_work_exited OR anchor.expires_at<=clock_timestamp()
        OR (anchor.owner_id,anchor.owner_incarnation,anchor.fencing_token)
            IS DISTINCT FROM (NEW.owner_id,NEW.owner_incarnation,NEW.execution_fencing_token)
        OR (SELECT count(*) FROM materialization.retained_read_holds h WHERE h.attempt_id=NEW.attempt_id
            AND h.state='HELD' AND (h.execution_anchor,h.owner_id,h.owner_incarnation,h.execution_fencing_token,
                h.control_epoch,h.base_generation_id)
                = (NEW.execution_anchor,NEW.owner_id,NEW.owner_incarnation,NEW.execution_fencing_token,
                    attempt.control_epoch,attempt.base_generation_id))<>3
        OR NOT EXISTS (SELECT 1 FROM materialization.retained_read_holds h
            WHERE h.attempt_id=NEW.attempt_id AND h.role='BASE_PHYSICAL'
                AND (h.selected_snapshot,h.catalog_sha256,h.table_uuid,h.table_location,h.physical_schema_sha256)
                    = (NEW.base_read_snapshot,NEW.base_catalog_sha256,NEW.base_table_uuid,NEW.base_location,
                        NEW.base_schema_sha256)) THEN
        RAISE EXCEPTION 'retained execution requires all original held roles and live coordinator work';
    END IF;
    IF EXISTS (SELECT 1 FROM task_state_journal t WHERE t.query_id=NEW.execution_anchor AND t.admission_seal IS NOT NULL)
        OR EXISTS (SELECT 1 FROM query_state_journal q WHERE q.query_id=NEW.execution_anchor
            AND q.state IN ('FINISHED','FAILED','CANCELLED')) THEN
        RAISE EXCEPTION 'retained execution cannot enroll after original issuance or terminal history';
    END IF;
    INSERT INTO materialization.retained_execution_enrollments
        (attempt_id,execution_anchor,owner_id,owner_incarnation,owner_fencing_token,control_epoch,
         read_scope_sha256,strategy_plan_sha256)
    VALUES (NEW.attempt_id,NEW.execution_anchor,NEW.owner_id,NEW.owner_incarnation,NEW.execution_fencing_token,
        attempt.control_epoch,NEW.read_scope_sha256,NEW.strategy_plan_sha256);
    RETURN NEW;
END $$;
CREATE TRIGGER materialization_retained_execution_enroll AFTER INSERT ON materialization.attempt_plan_admissions
    FOR EACH ROW EXECUTE FUNCTION materialization.enroll_retained_execution();

CREATE FUNCTION materialization.capture_retained_task_issuance()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    enrolled materialization.retained_execution_enrollments%ROWTYPE;
    anchor execution_anchor%ROWTYPE;
BEGIN
    SELECT * INTO enrolled FROM materialization.retained_execution_enrollments e WHERE e.execution_anchor=NEW.query_id;
    IF NOT FOUND THEN
        IF EXISTS (SELECT 1 FROM materialization.attempts a JOIN materialization.retained_read_holds h
            ON h.attempt_id=a.attempt_id WHERE a.execution_anchor=NEW.query_id) THEN
            RAISE EXCEPTION 'retained task issuance requires original enrolled plan';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO anchor FROM execution_anchor WHERE execution_id=NEW.query_id FOR SHARE;
    SELECT * INTO enrolled FROM materialization.retained_execution_enrollments e
        WHERE e.execution_anchor=NEW.query_id FOR UPDATE;
    IF NEW.canonical_drain_identity IS NULL OR NEW.state<>'SCHEDULED' OR NEW.worker_id IS NULL
        OR NEW.recovery_drain_receipt IS NOT NULL OR anchor.recovery_drain_state<>0
        OR anchor.coordinator_work_token IS DISTINCT FROM enrolled.owner_fencing_token
        OR anchor.coordinator_work_exited OR anchor.expires_at<=clock_timestamp()
        OR (anchor.owner_id,anchor.owner_incarnation,anchor.fencing_token)
            IS DISTINCT FROM (enrolled.owner_id,enrolled.owner_incarnation,enrolled.owner_fencing_token)
        OR (NEW.coordinator_id,NEW.owner_incarnation,NEW.owner_fencing_token)
            IS DISTINCT FROM (enrolled.owner_id,enrolled.owner_incarnation,enrolled.owner_fencing_token)
        OR EXISTS (SELECT 1 FROM materialization.retained_execution_terminals t WHERE t.attempt_id=enrolled.attempt_id)
        OR EXISTS (SELECT 1 FROM materialization.retained_execution_drain_receipts r WHERE r.attempt_id=enrolled.attempt_id)
        THEN RAISE EXCEPTION 'retained task issuance requires the exact open original owner and canonical identity';
    END IF;
    INSERT INTO materialization.retained_execution_tasks
        (issuance_event_id,attempt_id,task_id,worker_id,seal_sha256,attempt_sha256,remote_shuffle)
    VALUES (NEW.event_id,enrolled.attempt_id,NEW.task_id,NEW.worker_id,encode(sha256(NEW.admission_seal),'hex'),
        NEW.canonical_drain_identity->>'attemptSha256',(NEW.canonical_drain_identity->>'remoteShuffle')::boolean);
    RETURN NEW;
END $$;
CREATE TRIGGER materialization_retained_task_issuance AFTER INSERT ON task_state_journal
    FOR EACH ROW WHEN (NEW.admission_seal IS NOT NULL) EXECUTE FUNCTION materialization.capture_retained_task_issuance();

CREATE FUNCTION materialization.preserve_retained_task()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP<>'UPDATE' THEN RAISE EXCEPTION 'retained task evidence is irreversible'; END IF;
    IF (OLD.issuance_event_id,OLD.attempt_id,OLD.task_id,OLD.worker_id,OLD.seal_sha256,OLD.attempt_sha256,
            OLD.remote_shuffle,OLD.issued_at)
        IS DISTINCT FROM
        (NEW.issuance_event_id,NEW.attempt_id,NEW.task_id,NEW.worker_id,NEW.seal_sha256,NEW.attempt_sha256,
            NEW.remote_shuffle,NEW.issued_at)
        OR OLD.drained_at IS NOT NULL OR NEW.drained_at IS NULL OR NEW.receipt IS NULL THEN
        RAISE EXCEPTION 'retained task identity and first positive drain are immutable';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER materialization_retained_task_immutable BEFORE UPDATE OR DELETE
    ON materialization.retained_execution_tasks FOR EACH ROW EXECUTE FUNCTION materialization.preserve_retained_task();

CREATE FUNCTION materialization.protect_retained_task_issuance()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM materialization.retained_execution_tasks t WHERE t.issuance_event_id=OLD.event_id
        AND (TG_OP<>'DELETE' OR t.drained_at IS NULL)) THEN
        RAISE EXCEPTION 'retained execution requires its original issued task until positive drain';
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER materialization_retained_task_delete BEFORE DELETE ON task_state_journal
    FOR EACH ROW EXECUTE FUNCTION materialization.protect_retained_task_issuance();
CREATE TRIGGER materialization_retained_task_identity BEFORE UPDATE OF
    id,event_id,query_id,task_id,worker_id,state,stage_id,report_sequence,timestamp_ms,coordinator_id,epoch,
    worker_host,worker_http_port,owner_incarnation,owner_fencing_token,admission_seal,physical_write_allocation,
    managed_source_reads,canonical_drain_identity ON task_state_journal
    FOR EACH ROW EXECUTE FUNCTION materialization.protect_retained_task_issuance();

CREATE FUNCTION materialization.prevent_retained_task_truncate()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM materialization.retained_execution_tasks t WHERE t.drained_at IS NULL) THEN
        RAISE EXCEPTION 'truncation would discard undrained retained task issuance';
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER materialization_retained_task_truncate BEFORE TRUNCATE ON task_state_journal
    FOR EACH STATEMENT EXECUTE FUNCTION materialization.prevent_retained_task_truncate();

-- Both existing positive drain producers retain the same exact original joined receipt.
CREATE FUNCTION materialization.record_retained_task_receipt(
    p_execution TEXT, p_task TEXT, p_incarnation TEXT, p_token BIGINT, p_attempt_sha TEXT,
    p_receipt BYTEA, p_kind TEXT)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    enrolled materialization.retained_execution_enrollments%ROWTYPE;
    root materialization.retained_execution_tasks%ROWTYPE;
BEGIN
    SELECT * INTO enrolled FROM materialization.retained_execution_enrollments e WHERE e.execution_anchor=p_execution;
    IF NOT FOUND THEN RETURN; END IF;
    SELECT * INTO root FROM materialization.retained_execution_tasks t
        WHERE t.attempt_id=enrolled.attempt_id AND t.task_id=p_task FOR UPDATE;
    IF NOT FOUND OR p_incarnation IS DISTINCT FROM enrolled.owner_incarnation
        OR p_token IS DISTINCT FROM enrolled.owner_fencing_token
        OR p_attempt_sha IS DISTINCT FROM root.attempt_sha256::text
        OR p_receipt IS NULL OR octet_length(p_receipt) NOT BETWEEN 1 AND 65536
        OR p_kind NOT IN ('LOCAL','RECOVERED') THEN
        RAISE EXCEPTION 'joined drain differs from original retained task issuance';
    END IF;
    IF root.drained_at IS NOT NULL THEN RETURN; END IF;
    IF NOT EXISTS (SELECT 1 FROM task_state_journal t WHERE t.event_id=root.issuance_event_id
        AND (t.query_id,t.task_id,t.worker_id,t.coordinator_id,t.owner_incarnation,t.owner_fencing_token,
            encode(sha256(t.admission_seal),'hex'),t.canonical_drain_identity->>'attemptSha256',
            (t.canonical_drain_identity->>'remoteShuffle')::boolean)
            = (p_execution,p_task,root.worker_id,enrolled.owner_id,enrolled.owner_incarnation,
                enrolled.owner_fencing_token,root.seal_sha256::text,root.attempt_sha256::text,root.remote_shuffle)) THEN
        RAISE EXCEPTION 'original retained task journal issuance is missing or changed';
    END IF;
    UPDATE materialization.retained_execution_tasks SET drained_at=GREATEST(clock_timestamp(),root.issued_at),
        drain_kind=p_kind,receipt=p_receipt WHERE issuance_event_id=root.issuance_event_id;
END $$;
CREATE FUNCTION materialization.capture_recovered_retained_task_drain()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.recovery_drain_receipt IS NULL AND NEW.recovery_drain_receipt IS NOT NULL
        AND EXISTS (SELECT 1 FROM materialization.retained_execution_tasks t
            WHERE t.issuance_event_id=NEW.event_id) THEN
        PERFORM materialization.record_retained_task_receipt(NEW.query_id,NEW.task_id,NEW.owner_incarnation,
            NEW.owner_fencing_token,NEW.canonical_drain_identity->>'attemptSha256',
            NEW.recovery_drain_receipt,'RECOVERED');
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER materialization_retained_task_recovered_drain AFTER UPDATE OF recovery_drain_receipt ON task_state_journal
    FOR EACH ROW EXECUTE FUNCTION materialization.capture_recovered_retained_task_drain();

-- Called at actual fresh fenced terminal publication, or the exact successor
-- transaction which creates a terminal following confirmed predecessor drain.
CREATE FUNCTION materialization.record_retained_execution_terminal(
    p_execution TEXT,p_event UUID,p_owner TEXT,p_incarnation TEXT,p_token BIGINT,p_recovered BOOLEAN)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    enrolled materialization.retained_execution_enrollments%ROWTYPE;
    anchor execution_anchor%ROWTYPE;
    terminal query_state_journal%ROWTYPE;
BEGIN
    SELECT * INTO enrolled FROM materialization.retained_execution_enrollments e WHERE e.execution_anchor=p_execution;
    IF NOT FOUND THEN RETURN; END IF;
    SELECT * INTO anchor FROM execution_anchor a WHERE a.execution_id=p_execution FOR SHARE;
    SELECT * INTO enrolled FROM materialization.retained_execution_enrollments e WHERE e.execution_anchor=p_execution FOR UPDATE;
    SELECT * INTO terminal FROM query_state_journal q WHERE q.event_id=p_event AND q.query_id=p_execution;
    IF NOT FOUND OR terminal.state NOT IN ('FINISHED','FAILED','CANCELLED') OR terminal.terminal_outcome IS NULL
        OR terminal.coordinator_id IS DISTINCT FROM p_owner
        OR (anchor.owner_id,anchor.owner_incarnation,anchor.fencing_token) IS DISTINCT FROM (p_owner,p_incarnation,p_token)
        OR anchor.expires_at<=clock_timestamp()
        OR anchor.coordinator_work_token IS DISTINCT FROM enrolled.owner_fencing_token
        OR NOT ((NOT p_recovered AND anchor.recovery_drain_state=0 AND
                 (p_owner,p_incarnation,p_token)=(enrolled.owner_id,enrolled.owner_incarnation,enrolled.owner_fencing_token))
            OR (p_recovered AND anchor.recovery_drain_state=2 AND anchor.coordinator_work_exited
                AND p_token>enrolled.owner_fencing_token)) THEN
        RAISE EXCEPTION 'retained execution terminal requires an exact positive owned terminal publication';
    END IF;
    INSERT INTO materialization.retained_execution_terminals
        (attempt_id,event_id,coordinator_id,coordinator_incarnation,fencing_token,terminal_state,terminal_outcome)
    VALUES (enrolled.attempt_id,p_event,p_owner,p_incarnation,p_token,terminal.state,terminal.terminal_outcome);
END $$;

-- Read while the actual anchor retirement transaction still owns its exclusive
-- anchor and before the remote cleanup receipt is removed by anchor CASCADE.
-- Exactly one row is returned; ordinary un-enrolled queries are unaffected.
CREATE FUNCTION materialization.retained_execution_retirement_proof(
    p_execution TEXT,p_owner TEXT,p_incarnation TEXT,p_token BIGINT,p_local BOOLEAN)
RETURNS TABLE (enrolled BOOLEAN,ready BOOLEAN,admitted UUID,terminal_event UUID,retirement_kind TEXT,
    task_count BIGINT,coordinator_token BIGINT,remote_generation BIGINT,remote_converged TIMESTAMPTZ)
LANGUAGE plpgsql AS $$
DECLARE
    original materialization.retained_execution_enrollments%ROWTYPE;
    anchor execution_anchor%ROWTYPE;
    terminal materialization.retained_execution_terminals%ROWTYPE;
    remote_required BOOLEAN;
BEGIN
    enrolled := FALSE;
    ready := FALSE;
    SELECT * INTO original FROM materialization.retained_execution_enrollments e WHERE e.execution_anchor=p_execution;
    IF NOT FOUND THEN RETURN NEXT; RETURN; END IF;
    enrolled := TRUE;
    admitted := original.attempt_id;
    SELECT * INTO anchor FROM execution_anchor a WHERE a.execution_id=p_execution FOR SHARE;
    SELECT * INTO original FROM materialization.retained_execution_enrollments e WHERE e.execution_anchor=p_execution FOR UPDATE;
    IF (anchor.owner_id,anchor.owner_incarnation,anchor.fencing_token) IS DISTINCT FROM (p_owner,p_incarnation,p_token)
        OR anchor.expires_at<=clock_timestamp()
        OR anchor.coordinator_work_token IS DISTINCT FROM original.owner_fencing_token THEN
        RETURN NEXT; RETURN;
    END IF;
    IF p_local AND anchor.recovery_drain_state=0
        AND (p_owner,p_incarnation,p_token)=(original.owner_id,original.owner_incarnation,original.owner_fencing_token) THEN
        retirement_kind := 'LOCAL';
    ELSIF NOT p_local AND anchor.recovery_drain_state=2 AND anchor.coordinator_work_exited
        AND p_token>original.owner_fencing_token THEN
        retirement_kind := 'RECOVERED';
    ELSE RETURN NEXT; RETURN;
    END IF;
    SELECT * INTO terminal FROM materialization.retained_execution_terminals t WHERE t.attempt_id=original.attempt_id;
    IF NOT FOUND OR terminal.fencing_token>p_token THEN RETURN NEXT; RETURN; END IF;
    IF (terminal.fencing_token=original.owner_fencing_token AND
        (terminal.coordinator_id,terminal.coordinator_incarnation) IS DISTINCT FROM (original.owner_id,original.owner_incarnation))
        OR (terminal.fencing_token<>original.owner_fencing_token AND
            (terminal.coordinator_id,terminal.coordinator_incarnation,terminal.fencing_token)
                IS DISTINCT FROM (p_owner,p_incarnation,p_token)) THEN RETURN NEXT; RETURN; END IF;
    IF EXISTS (SELECT 1 FROM materialization.retained_execution_tasks t
        WHERE t.attempt_id=original.attempt_id AND t.drained_at IS NULL)
        OR EXISTS (SELECT 1 FROM task_state_journal t WHERE t.query_id=p_execution AND t.admission_seal IS NOT NULL
            AND NOT EXISTS (SELECT 1 FROM materialization.retained_execution_tasks r
                WHERE r.issuance_event_id=t.event_id AND r.attempt_id=original.attempt_id)) THEN
        RETURN NEXT; RETURN;
    END IF;
    SELECT count(*),COALESCE(bool_or(t.remote_shuffle),FALSE) INTO task_count,remote_required
        FROM materialization.retained_execution_tasks t WHERE t.attempt_id=original.attempt_id;
    IF to_regclass('shuffle.shuffle_query_scope') IS NOT NULL THEN
        IF EXISTS (SELECT 1 FROM shuffle.shuffle_query_scope s WHERE s.query_id=p_execution) THEN RETURN NEXT; RETURN; END IF;
    END IF;
    IF to_regclass('shuffle.shuffle_cleanup_intent') IS NOT NULL THEN
        SELECT i.revocation_generation,i.converged_at INTO remote_generation,remote_converged
            FROM shuffle.shuffle_cleanup_intent i WHERE i.query_id=p_execution;
        remote_required := remote_required OR FOUND;
    END IF;
    IF remote_required AND (to_regclass('shuffle.shuffle_query_scope') IS NULL
        OR remote_generation IS NULL OR remote_converged IS NULL
        OR remote_generation<original.owner_fencing_token OR remote_generation>p_token) THEN RETURN NEXT; RETURN; END IF;
    terminal_event := terminal.event_id;
    coordinator_token := anchor.coordinator_work_token;
    ready := TRUE;
    RETURN NEXT;
END $$;

-- The receipt producer is the existing exact anchor removal transaction.
-- Its proof is sampled before removal and inserted only for a removed anchor.
-- A retired-but-unenrolled or old-version anchor never gains a positive receipt.
CREATE FUNCTION materialization.validate_retained_execution_drain_receipt()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    original materialization.retained_execution_enrollments%ROWTYPE;
    terminal materialization.retained_execution_terminals%ROWTYPE;
BEGIN
    SELECT * INTO original FROM materialization.retained_execution_enrollments e WHERE e.attempt_id=NEW.attempt_id;
    SELECT * INTO terminal FROM materialization.retained_execution_terminals t WHERE t.attempt_id=NEW.attempt_id;
    IF NOT FOUND OR terminal.event_id<>NEW.terminal_event_id
        OR terminal.fencing_token>NEW.retirement_fencing_token
        OR NEW.coordinator_work_token<>original.owner_fencing_token
        OR NOT ((NEW.retirement_kind='LOCAL' AND
                (NEW.retirement_owner,NEW.retirement_incarnation,NEW.retirement_fencing_token)
                    = (original.owner_id,original.owner_incarnation,original.owner_fencing_token))
            OR (NEW.retirement_kind='RECOVERED' AND NEW.retirement_fencing_token>original.owner_fencing_token))
        OR NEW.task_count<>(SELECT count(*) FROM materialization.retained_execution_tasks t
            WHERE t.attempt_id=NEW.attempt_id)
        OR EXISTS (SELECT 1 FROM materialization.retained_execution_tasks t WHERE t.attempt_id=NEW.attempt_id
            AND t.drained_at IS NULL)
        OR (NEW.remote_revocation_generation IS NULL AND EXISTS (SELECT 1 FROM materialization.retained_execution_tasks t
            WHERE t.attempt_id=NEW.attempt_id AND t.remote_shuffle))
        OR (NEW.remote_revocation_generation IS NOT NULL AND
            (NEW.remote_revocation_generation<original.owner_fencing_token
                OR NEW.remote_revocation_generation>NEW.retirement_fencing_token)) THEN
        RAISE EXCEPTION 'retained execution receipt differs from its original terminal and complete positive task evidence';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER materialization_retained_execution_receipt_validate BEFORE INSERT
    ON materialization.retained_execution_drain_receipts FOR EACH ROW
    EXECUTE FUNCTION materialization.validate_retained_execution_drain_receipt();
