-- A positive pre-dispatch allocation closure is distinct from an admitted plan.
-- No original held role, plan, terminal or drain is reclassified retrospectively.
ALTER TABLE materialization.retained_read_holds
    ADD COLUMN allocation_protocol VARCHAR(32) CHECK (allocation_protocol IS NULL
        OR allocation_protocol='PREDISPATCH_FENCED_V1');
CREATE UNIQUE INDEX materialization_retained_allocation_target
    ON materialization.retained_read_holds(execution_anchor)
    WHERE allocation_protocol='PREDISPATCH_FENCED_V1' AND role='TARGET';

-- NULL scope_kind remains the original admitted plan. The generated conditional
-- keys preserve the old mandatory enrollment FK for every admitted row, and bind
-- an allocation-only row to its actual original TARGET. Neither scope is inferred
-- by absence of an enrollment. The same exact terminal scope must be retired.
ALTER TABLE materialization.retained_execution_terminals
    ADD COLUMN scope_kind VARCHAR(16) CHECK (scope_kind IS NULL OR scope_kind='ALLOCATION_ONLY'),
    ADD COLUMN admitted_attempt_id UUID GENERATED ALWAYS AS (
        CASE WHEN scope_kind IS NULL THEN attempt_id ELSE NULL END) STORED,
    ADD COLUMN allocation_attempt_id UUID GENERATED ALWAYS AS (
        CASE WHEN scope_kind='ALLOCATION_ONLY' THEN attempt_id ELSE NULL END) STORED,
    ADD COLUMN allocation_role VARCHAR(16) GENERATED ALWAYS AS (
        CASE WHEN scope_kind='ALLOCATION_ONLY' THEN 'TARGET' ELSE NULL END) STORED,
    ADD COLUMN scope_key VARCHAR(16) GENERATED ALWAYS AS (
        COALESCE(scope_kind,'ADMITTED_PLAN')) STORED,
    ADD CONSTRAINT retained_terminal_attempt_fk FOREIGN KEY (attempt_id)
        REFERENCES materialization.attempts(attempt_id),
    ADD CONSTRAINT retained_terminal_admitted_fk FOREIGN KEY (admitted_attempt_id)
        REFERENCES materialization.retained_execution_enrollments(attempt_id),
    ADD CONSTRAINT retained_terminal_allocation_fk FOREIGN KEY (allocation_attempt_id,allocation_role)
        REFERENCES materialization.retained_read_holds(attempt_id,role),
    ADD CONSTRAINT retained_terminal_allocation_state CHECK (
        scope_kind IS NULL OR terminal_state IN ('FAILED','CANCELLED')),
    ADD CONSTRAINT retained_terminal_scope_unique UNIQUE (attempt_id,event_id,scope_key),
    DROP CONSTRAINT retained_execution_terminals_attempt_id_fkey;
ALTER TABLE materialization.retained_execution_drain_receipts
    ADD COLUMN scope_kind VARCHAR(16) CHECK (scope_kind IS NULL OR scope_kind='ALLOCATION_ONLY'),
    ADD COLUMN admitted_attempt_id UUID GENERATED ALWAYS AS (
        CASE WHEN scope_kind IS NULL THEN attempt_id ELSE NULL END) STORED,
    ADD COLUMN allocation_attempt_id UUID GENERATED ALWAYS AS (
        CASE WHEN scope_kind='ALLOCATION_ONLY' THEN attempt_id ELSE NULL END) STORED,
    ADD COLUMN allocation_role VARCHAR(16) GENERATED ALWAYS AS (
        CASE WHEN scope_kind='ALLOCATION_ONLY' THEN 'TARGET' ELSE NULL END) STORED,
    ADD COLUMN scope_key VARCHAR(16) GENERATED ALWAYS AS (
        COALESCE(scope_kind,'ADMITTED_PLAN')) STORED,
    ADD CONSTRAINT retained_drain_attempt_fk FOREIGN KEY (attempt_id)
        REFERENCES materialization.attempts(attempt_id),
    ADD CONSTRAINT retained_drain_admitted_fk FOREIGN KEY (admitted_attempt_id)
        REFERENCES materialization.retained_execution_enrollments(attempt_id),
    ADD CONSTRAINT retained_drain_allocation_fk FOREIGN KEY (allocation_attempt_id,allocation_role)
        REFERENCES materialization.retained_read_holds(attempt_id,role),
    ADD CONSTRAINT retained_drain_scope_fk FOREIGN KEY (attempt_id,terminal_event_id,scope_key)
        REFERENCES materialization.retained_execution_terminals(attempt_id,event_id,scope_key),
    ADD CONSTRAINT retained_drain_allocation_task_count CHECK (scope_kind IS NULL OR task_count=0),
    DROP CONSTRAINT retained_execution_drain_receipts_attempt_id_fkey;

-- The inception and all subsequent positive allocation checks share one predicate.
-- Durable task/write counterparts also survive ordinary journal retirement. A
-- retained allocation is not an alternate plan or a compacted-absence proof.
CREATE FUNCTION materialization.allocation_has_no_execution_history(p_attempt UUID,p_execution VARCHAR)
RETURNS BOOLEAN LANGUAGE SQL STABLE STRICT AS $$
    SELECT NOT EXISTS (SELECT 1 FROM materialization.attempt_plan_admissions a WHERE a.attempt_id=p_attempt)
        AND NOT EXISTS (SELECT 1 FROM materialization.retained_execution_enrollments e WHERE e.attempt_id=p_attempt)
        AND NOT EXISTS (SELECT 1 FROM materialization.retained_execution_tasks t WHERE t.attempt_id=p_attempt)
        AND NOT EXISTS (SELECT 1 FROM task_state_journal t WHERE t.query_id=p_execution)
        AND NOT EXISTS (SELECT 1 FROM managed_source_task_read_roots r WHERE r.execution_id=p_execution)
        AND NOT EXISTS (SELECT 1 FROM retired_physical_write_issuance r WHERE r.query_id=p_execution)
        AND NOT EXISTS (SELECT 1 FROM write_commit_journal j WHERE j.query_id=p_execution)
        AND NOT EXISTS (SELECT 1 FROM write_commit_receipts r WHERE r.query_id=p_execution)
        AND NOT EXISTS (SELECT 1 FROM write_commit_quarantine q WHERE q.query_id=p_execution)
        AND NOT EXISTS (SELECT 1 FROM materialization.native_commit_capture c WHERE c.query_id=p_execution)
        AND NOT EXISTS (SELECT 1 FROM materialization.commit_evidence c WHERE c.attempt_id=p_attempt)
$$;

-- The caller already holds the live anchor or is validating its exact retired
-- receipt. Original role count, relation identity and pin ownership remain the
-- immutable V203/V225/V226/V228 set, including the original base when applicable.
CREATE FUNCTION materialization.allocation_only_original(p_attempt UUID)
RETURNS materialization.retained_read_holds LANGUAGE SQL STABLE STRICT AS $$
    SELECT target.* FROM materialization.retained_read_holds target
    JOIN materialization.attempts attempt ON attempt.attempt_id=target.attempt_id
    WHERE target.attempt_id=p_attempt AND target.role='TARGET'
        AND target.allocation_protocol='PREDISPATCH_FENCED_V1'
        AND (target.execution_anchor,target.control_epoch)=(attempt.execution_anchor,attempt.control_epoch)
        AND target.base_generation_id IS NOT DISTINCT FROM attempt.base_generation_id
        AND (SELECT count(*) FROM materialization.retained_read_holds h WHERE h.attempt_id=p_attempt
            AND h.state='HELD' AND h.allocation_protocol='PREDISPATCH_FENCED_V1'
            AND (h.execution_anchor,h.owner_id,h.owner_incarnation,h.execution_fencing_token,h.control_epoch)
                = (target.execution_anchor,target.owner_id,target.owner_incarnation,target.execution_fencing_token,
                    target.control_epoch))=CASE WHEN attempt.refresh_kind='FULL' THEN 1 ELSE 3 END
        AND materialization.allocation_has_no_execution_history(p_attempt,target.execution_anchor)
$$;


CREATE OR REPLACE FUNCTION materialization.require_retained_read_owner(
    p_attempt UUID, p_anchor VARCHAR, p_owner VARCHAR, p_incarnation VARCHAR, p_fence BIGINT, p_epoch BIGINT)
RETURNS materialization.attempts LANGUAGE plpgsql AS $$
DECLARE
    anchor execution_anchor%ROWTYPE;
    attempt materialization.attempts%ROWTYPE;
    capability materialization.write_capabilities%ROWTYPE;
    leader distributed_lease%ROWTYPE;
BEGIN
    SELECT * INTO anchor FROM execution_anchor WHERE execution_id = p_anchor FOR UPDATE;
    IF NOT FOUND OR (anchor.owner_id, anchor.owner_incarnation, anchor.fencing_token)
            IS DISTINCT FROM (p_owner, p_incarnation, p_fence)
            OR anchor.expires_at IS NULL OR anchor.expires_at <= clock_timestamp()
            OR anchor.recovery_drain_state <> 0 THEN
        RAISE EXCEPTION 'retained read hold requires the original live execution anchor';
    END IF;
    SELECT * INTO attempt FROM materialization.attempts a WHERE a.attempt_id = p_attempt FOR UPDATE;
    IF NOT FOUND OR attempt.execution_anchor <> p_anchor OR attempt.control_epoch <> p_epoch
            OR attempt.state <> 'BUILDING'
            OR NOT ((attempt.refresh_kind='FULL' AND attempt.base_generation_id IS NULL)
                OR (attempt.refresh_kind IN ('INCREMENTAL_AFFECTED_KEY','INCREMENTAL_PARTITION_REPLACE','INCREMENTAL_APPEND_ONLY')
                    AND attempt.base_generation_id IS NOT NULL))
            OR attempt.requesting_principal <> attempt.definer_principal
            OR attempt.lease_expires_at <= clock_timestamp()
            OR (SELECT count(*) FROM materialization.attempts a WHERE a.execution_anchor = p_anchor) <> 1 THEN
        RAISE EXCEPTION 'retained read hold requires the original building retained attempt';
    END IF;
    SELECT * INTO capability FROM materialization.write_capabilities c WHERE c.attempt_id = p_attempt FOR SHARE;
    IF NOT FOUND OR capability.expires_at <= clock_timestamp()
            OR (capability.source_vector_hash, capability.control_epoch, capability.definer_principal,
                capability.candidate_catalog, capability.candidate_schema, capability.candidate_table)
                IS DISTINCT FROM (attempt.source_vector_hash, attempt.control_epoch, attempt.definer_principal,
                attempt.candidate_catalog, attempt.candidate_schema, attempt.candidate_table) THEN
        RAISE EXCEPTION 'retained read hold requires the current exact write capability';
    END IF;
    SELECT * INTO leader FROM distributed_lease WHERE lease_key = 'coordinator_leader' FOR SHARE;
    IF NOT FOUND OR leader.epoch <> p_epoch OR leader.expires_at <= clock_timestamp() THEN
        RAISE EXCEPTION 'retained read hold requires the current control epoch';
    END IF;
    IF EXISTS (SELECT 1 FROM materialization.attempt_plan_admissions a WHERE a.attempt_id = p_attempt)
            OR EXISTS (SELECT 1 FROM write_commit_journal j WHERE j.query_id = p_anchor)
            OR EXISTS (SELECT 1 FROM write_commit_receipts r WHERE r.query_id = p_anchor) THEN
        RAISE EXCEPTION 'retained read acquisition must precede original plan admission and redo';
    END IF;
    IF EXISTS (SELECT 1 FROM query_state_journal q WHERE q.query_id=p_anchor
            AND q.state IN ('FINISHED','FAILED','CANCELLED'))
        OR EXISTS (SELECT 1 FROM materialization.retained_execution_terminals t WHERE t.attempt_id=p_attempt)
        OR EXISTS (SELECT 1 FROM materialization.retained_execution_drain_receipts d WHERE d.attempt_id=p_attempt) THEN
        RAISE EXCEPTION 'terminal allocation cannot acquire more retained inputs';
    END IF;
    RETURN attempt;
END $$;

CREATE OR REPLACE FUNCTION materialization.validate_retained_read_hold()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    attempt materialization.attempts%ROWTYPE;
    base materialization.generations%ROWTYPE;
    vector JSONB;
    anchor execution_anchor%ROWTYPE;
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'retained read holds cannot be deleted without a durable release protocol';
    END IF;
    IF TG_OP = 'UPDATE' THEN
        IF (NEW.attempt_id, NEW.role, NEW.execution_anchor, NEW.owner_id, NEW.owner_incarnation,
                NEW.execution_fencing_token, NEW.control_epoch, NEW.base_generation_id, NEW.base_producing_attempt_id,
                NEW.connector_id, NEW.catalog_name, NEW.schema_name, NEW.table_name, NEW.snapshot_token,
                NEW.schema_fingerprint, NEW.policy_fingerprint, NEW.observed_at, NEW.selected_snapshot,
                NEW.source_identity, NEW.catalog_sha256, NEW.table_uuid, NEW.table_location,
                NEW.physical_schema_sha256, NEW.pin_owner, NEW.read_relation_key, NEW.created_at, NEW.allocation_protocol)
            IS DISTINCT FROM
            (OLD.attempt_id, OLD.role, OLD.execution_anchor, OLD.owner_id, OLD.owner_incarnation,
                OLD.execution_fencing_token, OLD.control_epoch, OLD.base_generation_id, OLD.base_producing_attempt_id,
                OLD.connector_id, OLD.catalog_name, OLD.schema_name, OLD.table_name, OLD.snapshot_token,
                OLD.schema_fingerprint, OLD.policy_fingerprint, OLD.observed_at, OLD.selected_snapshot,
                OLD.source_identity, OLD.catalog_sha256, OLD.table_uuid, OLD.table_location,
                OLD.physical_schema_sha256, OLD.pin_owner, OLD.read_relation_key, OLD.created_at, OLD.allocation_protocol) THEN
            RAISE EXCEPTION 'retained read hold identity is immutable';
        END IF;
        PERFORM materialization.require_retained_read_owner(NEW.attempt_id, NEW.execution_anchor, NEW.owner_id,
            NEW.owner_incarnation, NEW.execution_fencing_token, NEW.control_epoch);
        IF OLD.state = 'RESERVED' AND NEW.state = 'ACQUIRING' THEN
            NEW.acquiring_at := GREATEST(clock_timestamp(), OLD.created_at);
            NEW.held_at := NULL;
            NEW.receipt_source_identity := NULL;
        ELSIF OLD.state = 'ACQUIRING' AND NEW.state = 'HELD'
                AND NEW.acquiring_at = OLD.acquiring_at AND NEW.receipt_source_identity = OLD.source_identity THEN
            NEW.held_at := GREATEST(clock_timestamp(), OLD.acquiring_at);
        ELSE
            RAISE EXCEPTION 'retained read hold requires ordered acquisition and explicit receipt';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.state <> 'RESERVED' THEN
        RAISE EXCEPTION 'retained read hold must be reserved before acquisition';
    END IF;
    attempt := materialization.require_retained_read_owner(NEW.attempt_id, NEW.execution_anchor, NEW.owner_id,
        NEW.owner_incarnation, NEW.execution_fencing_token, NEW.control_epoch);
    IF attempt.base_generation_id IS DISTINCT FROM NEW.base_generation_id THEN
        RAISE EXCEPTION 'retained read hold requires the exact original base generation';
    END IF;
    IF attempt.refresh_kind IN ('INCREMENTAL_PARTITION_REPLACE','INCREMENTAL_APPEND_ONLY') THEN
        IF ((NEW.role IN ('TARGET','BASE_PHYSICAL')) IS DISTINCT FROM (NEW.read_relation_key IS NOT NULL))
            OR (NEW.read_relation_key IS NOT NULL AND btrim(NEW.read_relation_key)='')
            OR EXISTS (SELECT 1 FROM materialization.source_pins p WHERE p.attempt_id=attempt.attempt_id) THEN
            RAISE EXCEPTION 'connector interval retained read requires only its original role owners and exact planner keys';
        END IF;
    ELSIF attempt.refresh_kind='INCREMENTAL_AFFECTED_KEY' AND NEW.read_relation_key IS NOT NULL THEN
        RAISE EXCEPTION 'affected-key membership retains its original admission scope';
   END IF;
    IF attempt.refresh_kind='FULL' THEN
        IF NEW.role <> 'TARGET' OR NEW.base_generation_id IS NOT NULL OR NEW.base_producing_attempt_id IS NOT NULL
            OR EXISTS (SELECT 1 FROM materialization.source_pins p WHERE p.attempt_id=attempt.attempt_id) THEN
            RAISE EXCEPTION 'full retained read requires only its original target, without an ordinary source-pin row';
        END IF;
    ELSE
        -- This is the same row lock taken by collection before any physical drop.
        SELECT * INTO base FROM materialization.generations g WHERE g.generation_id = NEW.base_generation_id FOR UPDATE;
        IF NOT FOUND OR base.state <> 'PUBLISHED' OR base.producing_attempt_id <> NEW.base_producing_attempt_id
                OR (base.tenant_id, base.object_name, base.incarnation_id, base.definition_revision)
                    IS DISTINCT FROM (attempt.tenant_id, attempt.object_name, attempt.incarnation_id, attempt.definition_revision)
                OR NOT EXISTS (SELECT 1 FROM materialization.objects o WHERE o.tenant_id = base.tenant_id
                    AND o.object_name = base.object_name AND o.published_generation_id = base.generation_id) THEN
            RAISE EXCEPTION 'retained read hold requires the exact current published base';
        END IF;
        IF NOT EXISTS (
            SELECT 1 FROM materialization.attempt_plan_admissions prior
            JOIN materialization.native_commit_capture captured ON captured.query_id = prior.execution_anchor
                AND captured.plan_admission_id = prior.attempt_id
            JOIN materialization.commit_evidence evidence ON evidence.attempt_id = prior.attempt_id
                AND evidence.commit_fingerprint = captured.commit_fingerprint
                AND evidence.manifest_hash = encode(captured.manifest_sha256, 'hex')
            WHERE prior.attempt_id = base.producing_attempt_id
                AND (NEW.role <> 'BASE_PHYSICAL' OR
                    (base.physical_catalog, base.physical_schema, base.physical_table, captured.published_version,
                        prior.output_catalog_sha256, prior.output_table_uuid, prior.output_location, prior.output_schema_sha256)
                    = (NEW.catalog_name, NEW.schema_name, NEW.table_name, NEW.selected_snapshot,
                        NEW.catalog_sha256, NEW.table_uuid, NEW.table_location, NEW.physical_schema_sha256))) THEN
            RAISE EXCEPTION 'retained read hold requires the original admitted base publication';
        END IF;
        PERFORM 1 FROM materialization.reader_pins p WHERE p.generation_id = base.generation_id
            AND p.reader_kind = 'REFRESH_ATTEMPT' AND p.reader_id = attempt.attempt_id::text
            AND p.owner = 'materialization-attempt:' || attempt.attempt_id::text
            AND p.expires_at > clock_timestamp() FOR UPDATE;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'retained read hold requires the original live base reader';
        END IF;
    END IF;
    IF NEW.role <> 'BASE_PHYSICAL' THEN
        vector := CASE WHEN NEW.role = 'TARGET' THEN attempt.source_vector ELSE base.source_vector END;
        IF jsonb_array_length(vector->'entries') <> 1 OR NOT EXISTS (
            SELECT 1 FROM jsonb_array_elements(vector->'entries') entry
            WHERE (entry->'source'->>'connectorId', entry->'source'->>'catalog', entry->'source'->>'schema',
                    entry->'source'->>'table', entry->'snapshot'->>'connectorId', entry->'snapshot'->>'snapshotToken',
                    entry->'snapshot'->>'schemaFingerprint', entry->'snapshot'->>'policyFingerprint',
                    entry->'snapshot'->>'observedAt', entry->'snapshot'->>'pinnable')
                = (NEW.connector_id, NEW.catalog_name, NEW.schema_name, NEW.table_name, NEW.connector_id,
                    NEW.snapshot_token, NEW.schema_fingerprint, NEW.policy_fingerprint, NEW.observed_at, 'true')) THEN
            RAISE EXCEPTION 'retained read hold does not match its original source vector';
        END IF;
    END IF;
    IF NEW.allocation_protocol IS NOT NULL THEN
        RAISE EXCEPTION 'retained allocation marker is an original database-produced fact';
    END IF;
    SELECT * INTO anchor FROM execution_anchor a WHERE a.execution_id=NEW.execution_anchor;
    IF anchor.coordinator_work_token=NEW.execution_fencing_token AND NOT anchor.coordinator_work_exited
        AND anchor.coordinator_work_domain IS NOT NULL
        AND anchor.coordinator_work_incarnation=NEW.owner_incarnation
        AND materialization.allocation_has_no_execution_history(NEW.attempt_id,NEW.execution_anchor)
        AND NOT EXISTS (SELECT 1 FROM query_state_journal q WHERE q.query_id=NEW.execution_anchor
            AND q.state IN ('FINISHED','FAILED','CANCELLED')) THEN
        NEW.allocation_protocol := 'PREDISPATCH_FENCED_V1';
    END IF;
    NEW.created_at := clock_timestamp();
    RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION materialization.require_complete_retained_read_set()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM materialization.retained_read_holds h WHERE h.attempt_id=NEW.attempt_id
        AND h.allocation_protocol IS DISTINCT FROM NEW.allocation_protocol) THEN
        RAISE EXCEPTION 'original retained role set requires the same allocation protocol';
    END IF;
    IF NEW.base_generation_id IS NULL THEN
        IF NEW.role <> 'TARGET' OR (SELECT count(*) FROM materialization.retained_read_holds h
            WHERE h.attempt_id=NEW.attempt_id) <> 1 THEN
            RAISE EXCEPTION 'full retained read requires the exact single TARGET member';
        END IF;
        RETURN NEW;
    END IF;
    IF (SELECT count(*) FROM materialization.retained_read_holds h WHERE h.attempt_id = NEW.attempt_id) <> 3
        OR NOT EXISTS (
        SELECT 1 FROM materialization.retained_read_holds target
        JOIN materialization.retained_read_holds before_hold ON before_hold.attempt_id = target.attempt_id
            AND before_hold.role = 'BEFORE'
        JOIN materialization.retained_read_holds base ON base.attempt_id = target.attempt_id
            AND base.role = 'BASE_PHYSICAL'
        WHERE target.attempt_id = NEW.attempt_id AND target.role = 'TARGET'
            AND (target.execution_anchor, target.owner_id, target.owner_incarnation, target.execution_fencing_token,
                target.control_epoch, target.base_generation_id, target.base_producing_attempt_id)
                = (before_hold.execution_anchor, before_hold.owner_id, before_hold.owner_incarnation,
                    before_hold.execution_fencing_token, before_hold.control_epoch, before_hold.base_generation_id,
                    before_hold.base_producing_attempt_id)
            AND (target.execution_anchor, target.owner_id, target.owner_incarnation, target.execution_fencing_token,
                target.control_epoch, target.base_generation_id, target.base_producing_attempt_id)
                = (base.execution_anchor, base.owner_id, base.owner_incarnation, base.execution_fencing_token,
                    base.control_epoch, base.base_generation_id, base.base_producing_attempt_id)
            AND (target.connector_id, target.catalog_name, target.schema_name, target.table_name,
                target.schema_fingerprint, target.policy_fingerprint, target.catalog_sha256, target.table_uuid,
                target.table_location, target.physical_schema_sha256)
                = (before_hold.connector_id, before_hold.catalog_name, before_hold.schema_name, before_hold.table_name,
                    before_hold.schema_fingerprint, before_hold.policy_fingerprint, before_hold.catalog_sha256,
                    before_hold.table_uuid, before_hold.table_location, before_hold.physical_schema_sha256)
            AND (base.connector_id, base.catalog_name, base.catalog_sha256)
                = (target.connector_id, target.catalog_name, target.catalog_sha256)
            AND (base.schema_name, base.table_name) <> (target.schema_name, target.table_name)
            AND base.table_uuid <> target.table_uuid) THEN
        RAISE EXCEPTION 'retained read reservation requires the exact three-role set';
    END IF;
    IF EXISTS (SELECT 1 FROM materialization.attempts a WHERE a.attempt_id=NEW.attempt_id
            AND a.refresh_kind='INCREMENTAL_APPEND_ONLY') AND NOT EXISTS (
        SELECT 1 FROM materialization.retained_read_holds target
        JOIN materialization.retained_read_holds before_hold ON before_hold.attempt_id=target.attempt_id
            AND before_hold.role='BEFORE'
        WHERE target.attempt_id=NEW.attempt_id AND target.role='TARGET'
            AND target.selected_snapshot<>before_hold.selected_snapshot
            AND target.source_identity<>before_hold.source_identity) THEN
        RAISE EXCEPTION 'append retained read requires distinct original endpoints';
    END IF;
    IF EXISTS (SELECT 1 FROM materialization.attempts a WHERE a.attempt_id=NEW.attempt_id
            AND a.refresh_kind IN ('INCREMENTAL_PARTITION_REPLACE','INCREMENTAL_APPEND_ONLY')) AND NOT EXISTS (
        SELECT 1 FROM materialization.retained_read_holds target
        JOIN materialization.retained_read_holds base ON base.attempt_id=target.attempt_id
            AND base.role='BASE_PHYSICAL'
        WHERE target.attempt_id=NEW.attempt_id AND target.role='TARGET'
            AND target.read_relation_key IS NOT NULL AND base.read_relation_key IS NOT NULL
            AND target.read_relation_key<>base.read_relation_key) THEN
        RAISE EXCEPTION 'connector interval retained read requires distinct original target and base planner keys';
    END IF;
    RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION materialization.validate_plan_admission()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    anchor execution_anchor%ROWTYPE;
    attempt materialization.attempts%ROWTYPE;
    capability materialization.write_capabilities%ROWTYPE;
    leader distributed_lease%ROWTYPE;
BEGIN
    -- Acquire the exclusive owner lock before the attempt. The existing AFTER
    -- enrollment takes this same lock; concurrent exact admissions never upgrade
    -- a shared owner lock while holding the attempt.
    SELECT * INTO anchor FROM execution_anchor WHERE execution_id = NEW.execution_anchor FOR UPDATE;
    SELECT * INTO attempt FROM materialization.attempts a WHERE a.attempt_id = NEW.attempt_id FOR UPDATE;
    IF NOT FOUND OR attempt.execution_anchor <> NEW.execution_anchor THEN
        RAISE EXCEPTION 'plan admission requires the exact reserved attempt and anchor';
    END IF;
    -- A retry observes immutable prior evidence; the store must compare the entire receipt.
    -- ON CONFLICT never mutates it. No new admission can follow redo admission or retirement.
    IF EXISTS (SELECT 1 FROM materialization.attempt_plan_admissions a WHERE a.attempt_id = NEW.attempt_id) THEN
        RETURN NEW;
    END IF;
    IF attempt.state <> 'BUILDING' OR attempt.refresh_kind NOT IN ('FULL', 'INCREMENTAL_AFFECTED_KEY','INCREMENTAL_PARTITION_REPLACE','INCREMENTAL_APPEND_ONLY')
            OR attempt.source_vector_hash <> NEW.source_vector_hash
            OR (attempt.refresh_kind = 'INCREMENTAL_AFFECTED_KEY') <> (NEW.affected_membership_sha256 IS NOT NULL)
            OR NEW.connector_interval_mode IS DISTINCT FROM (CASE attempt.refresh_kind
                WHEN 'INCREMENTAL_PARTITION_REPLACE' THEN 'PARTITION_REPLACE'
                WHEN 'INCREMENTAL_APPEND_ONLY' THEN 'APPEND_ONLY' ELSE NULL END)
            OR (anchor.owner_id, anchor.owner_incarnation, anchor.fencing_token)
                IS DISTINCT FROM (NEW.owner_id, NEW.owner_incarnation, NEW.execution_fencing_token)
            OR anchor.expires_at IS NULL OR anchor.expires_at <= clock_timestamp()
            OR attempt.lease_expires_at <= clock_timestamp()
            OR (SELECT count(*) FROM materialization.attempts a
                WHERE a.execution_anchor = NEW.execution_anchor) <> 1 THEN
        RAISE EXCEPTION 'plan admission requires a live building attempt with exact owner and source';
    END IF;
    SELECT * INTO capability FROM materialization.write_capabilities c WHERE c.attempt_id = NEW.attempt_id FOR SHARE;
    IF NOT FOUND OR capability.expires_at <= clock_timestamp()
            OR (capability.source_vector_hash, capability.control_epoch, capability.definer_principal,
                capability.candidate_catalog, capability.candidate_schema, capability.candidate_table)
                IS DISTINCT FROM (attempt.source_vector_hash, attempt.control_epoch, attempt.definer_principal,
                attempt.candidate_catalog, attempt.candidate_schema, attempt.candidate_table) THEN
        RAISE EXCEPTION 'plan admission requires the current exact issued write capability';
    END IF;
    SELECT * INTO leader FROM distributed_lease WHERE lease_key = 'coordinator_leader' FOR SHARE;
    IF NOT FOUND OR leader.epoch <> attempt.control_epoch OR leader.expires_at <= clock_timestamp() THEN
        RAISE EXCEPTION 'plan admission requires the current control epoch';
    END IF;
    IF attempt.refresh_kind='FULL'
        AND EXISTS (SELECT 1 FROM materialization.retained_read_holds h WHERE h.attempt_id=attempt.attempt_id) THEN
        IF EXISTS (SELECT 1 FROM materialization.source_pins p WHERE p.attempt_id=attempt.attempt_id)
            OR NOT EXISTS (SELECT 1 FROM materialization.retained_read_holds h
                WHERE h.attempt_id=attempt.attempt_id AND h.role='TARGET' AND h.state='HELD'
                    AND (h.execution_anchor,h.owner_id,h.owner_incarnation,h.execution_fencing_token,h.control_epoch)
                    = (NEW.execution_anchor,NEW.owner_id,NEW.owner_incarnation,NEW.execution_fencing_token,
                        attempt.control_epoch)
                    AND h.base_generation_id IS NULL
                    AND materialization.full_retained_read_scope_matches(
                        NEW.read_scope,h.read_relation_key,h.selected_snapshot,h.source_identity,h.catalog_sha256::text)) THEN
            RAISE EXCEPTION 'full retained admission requires the original positively held target and exact read scope';
        END IF;
    ELSIF attempt.refresh_kind IN ('INCREMENTAL_PARTITION_REPLACE','INCREMENTAL_APPEND_ONLY') THEN
        IF EXISTS (SELECT 1 FROM materialization.source_pins p WHERE p.attempt_id=attempt.attempt_id)
            OR (SELECT count(*) FROM materialization.retained_read_holds h
                WHERE h.attempt_id=attempt.attempt_id AND h.state='HELD'
                    AND (h.execution_anchor,h.owner_id,h.owner_incarnation,h.execution_fencing_token,
                        h.control_epoch,h.base_generation_id)
                    = (NEW.execution_anchor,NEW.owner_id,NEW.owner_incarnation,NEW.execution_fencing_token,
                        attempt.control_epoch,attempt.base_generation_id))<>3
            OR materialization.connector_retained_read_scope_matches(
                NEW.read_scope,NEW.attempt_id,NEW.connector_interval_mode,NEW.target_read) IS DISTINCT FROM TRUE THEN
            RAISE EXCEPTION 'connector interval retained admission requires the original complete held set and exact read scope';
        END IF;
    ELSE
        PERFORM 1 FROM materialization.source_pins p,
            jsonb_array_elements(attempt.source_vector->'entries') entry
        WHERE p.attempt_id = attempt.attempt_id AND p.state = 'ACQUIRED' AND p.expires_at > clock_timestamp()
            AND (p.connector_id, p.catalog_name, p.schema_name, p.table_name, p.snapshot_token,
                p.schema_fingerprint, p.policy_fingerprint)
                = (entry->'source'->>'connectorId', entry->'source'->>'catalog', entry->'source'->>'schema',
                    entry->'source'->>'table', entry->'snapshot'->>'snapshotToken',
                    entry->'snapshot'->>'schemaFingerprint', entry->'snapshot'->>'policyFingerprint') FOR SHARE OF p;
        IF NOT FOUND OR jsonb_array_length(attempt.source_vector->'entries') <> 1 THEN
            RAISE EXCEPTION 'plan admission requires this attempt''s exact live source hold';
        END IF;
    END IF;
    IF attempt.refresh_kind IN ('INCREMENTAL_AFFECTED_KEY','INCREMENTAL_PARTITION_REPLACE','INCREMENTAL_APPEND_ONLY') THEN
        PERFORM 1 FROM materialization.reader_pins p WHERE p.generation_id = attempt.base_generation_id
            AND p.reader_kind = 'REFRESH_ATTEMPT' AND p.reader_id = attempt.attempt_id::text
            AND p.owner = 'materialization-attempt:' || attempt.attempt_id::text
            AND p.expires_at > clock_timestamp() FOR SHARE;
        IF NOT FOUND THEN RAISE EXCEPTION 'incremental admission requires its live base-generation hold'; END IF;
    END IF;
    IF EXISTS (SELECT 1 FROM write_commit_journal j WHERE j.query_id = NEW.execution_anchor)
            OR EXISTS (SELECT 1 FROM write_commit_receipts r WHERE r.query_id = NEW.execution_anchor)
            OR EXISTS (SELECT 1 FROM materialization.native_commit_capture c WHERE c.query_id = NEW.execution_anchor) THEN
        RAISE EXCEPTION 'plan admission must precede the original write intent';
    END IF;
    IF attempt.refresh_kind IN ('INCREMENTAL_AFFECTED_KEY','INCREMENTAL_PARTITION_REPLACE','INCREMENTAL_APPEND_ONLY') AND NOT EXISTS (
            SELECT 1 FROM materialization.generations g
            JOIN materialization.attempt_plan_admissions prior ON prior.attempt_id = g.producing_attempt_id
            JOIN materialization.native_commit_capture captured ON captured.query_id = prior.execution_anchor
                AND captured.plan_admission_id = prior.attempt_id
            JOIN materialization.commit_evidence evidence ON evidence.attempt_id = prior.attempt_id
                AND evidence.commit_fingerprint = captured.commit_fingerprint
                AND evidence.manifest_hash = encode(captured.manifest_sha256, 'hex')
            JOIN materialization.objects o ON o.tenant_id = g.tenant_id AND o.object_name = g.object_name
                AND o.published_generation_id = g.generation_id
            WHERE g.generation_id = attempt.base_generation_id AND g.state = 'PUBLISHED'
                AND (captured.published_version, prior.output_catalog_sha256, prior.output_table_uuid,
                    prior.output_location, prior.output_schema_sha256)
                    = (NEW.base_read_snapshot, NEW.base_catalog_sha256, NEW.base_table_uuid,
                    NEW.base_location, NEW.base_schema_sha256)) THEN
        RAISE EXCEPTION 'incremental admission requires a previously admitted published base; full rebase required';
    END IF;
    NEW.admitted_at := clock_timestamp();
    RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION materialization.record_retained_execution_terminal(
    p_execution TEXT,p_event UUID,p_owner TEXT,p_incarnation TEXT,p_token BIGINT,p_recovered BOOLEAN)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    enrolled materialization.retained_execution_enrollments%ROWTYPE;
    anchor execution_anchor%ROWTYPE;
    terminal query_state_journal%ROWTYPE;
    allocation materialization.retained_read_holds%ROWTYPE;
    original_attempt UUID;
    original_owner TEXT;
    original_incarnation TEXT;
    original_token BIGINT;
    allocation_only BOOLEAN := FALSE;
BEGIN
    SELECT * INTO enrolled FROM materialization.retained_execution_enrollments e WHERE e.execution_anchor=p_execution;
    IF NOT FOUND AND NOT EXISTS (SELECT 1 FROM materialization.retained_read_holds h
        WHERE h.execution_anchor=p_execution AND h.role='TARGET'
            AND h.allocation_protocol='PREDISPATCH_FENCED_V1') THEN RETURN; END IF;
    SELECT * INTO anchor FROM execution_anchor a WHERE a.execution_id=p_execution FOR SHARE;
    SELECT * INTO enrolled FROM materialization.retained_execution_enrollments e WHERE e.execution_anchor=p_execution FOR UPDATE;
    IF FOUND THEN
        original_attempt := enrolled.attempt_id;
        original_owner := enrolled.owner_id;
        original_incarnation := enrolled.owner_incarnation;
        original_token := enrolled.owner_fencing_token;
    ELSE
        SELECT a.* INTO allocation FROM materialization.retained_read_holds h
            CROSS JOIN LATERAL materialization.allocation_only_original(h.attempt_id) a
            WHERE h.execution_anchor=p_execution AND h.role='TARGET'
                AND h.allocation_protocol='PREDISPATCH_FENCED_V1';
        IF allocation.attempt_id IS NULL THEN RETURN; END IF;
        original_attempt := allocation.attempt_id;
        original_owner := allocation.owner_id;
        original_incarnation := allocation.owner_incarnation;
        original_token := allocation.execution_fencing_token;
        allocation_only := TRUE;
    END IF;
    SELECT * INTO terminal FROM query_state_journal q WHERE q.event_id=p_event AND q.query_id=p_execution;
    IF NOT FOUND OR terminal.state NOT IN ('FINISHED','FAILED','CANCELLED') OR terminal.terminal_outcome IS NULL
        OR terminal.coordinator_id IS DISTINCT FROM p_owner
        OR (anchor.owner_id,anchor.owner_incarnation,anchor.fencing_token) IS DISTINCT FROM (p_owner,p_incarnation,p_token)
        OR anchor.expires_at<=clock_timestamp()
        OR anchor.coordinator_work_token IS DISTINCT FROM original_token
        OR NOT ((NOT p_recovered AND anchor.recovery_drain_state=0 AND
                 (p_owner,p_incarnation,p_token)=(original_owner,original_incarnation,original_token))
            OR (p_recovered AND anchor.recovery_drain_state=2 AND anchor.coordinator_work_exited
                AND p_token>original_token)) THEN
        RAISE EXCEPTION 'retained execution terminal requires an exact positive owned terminal publication';
    END IF;
    IF allocation_only AND terminal.state='FINISHED' THEN RETURN; END IF;
    INSERT INTO materialization.retained_execution_terminals
        (attempt_id,event_id,coordinator_id,coordinator_incarnation,fencing_token,terminal_state,terminal_outcome,scope_kind)
    VALUES (original_attempt,p_event,p_owner,p_incarnation,p_token,terminal.state,terminal.terminal_outcome,
        CASE WHEN allocation_only THEN 'ALLOCATION_ONLY' ELSE NULL END);
END $$;

-- Allocation terminals must be joined to the real owned journal publication.
CREATE FUNCTION materialization.validate_allocation_terminal()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    original materialization.retained_read_holds%ROWTYPE;
    anchor execution_anchor%ROWTYPE;
BEGIN
    SELECT * INTO original FROM materialization.retained_read_holds h
        WHERE h.attempt_id=NEW.attempt_id AND h.role='TARGET';
    SELECT * INTO anchor FROM execution_anchor a WHERE a.execution_id=original.execution_anchor FOR SHARE;
    SELECT * INTO original FROM materialization.allocation_only_original(NEW.attempt_id);
    IF original.attempt_id IS NULL OR anchor.execution_id IS NULL
        OR anchor.expires_at<=clock_timestamp()
        OR anchor.coordinator_work_token IS DISTINCT FROM original.execution_fencing_token
        OR anchor.coordinator_work_incarnation IS DISTINCT FROM original.owner_incarnation
        OR (anchor.owner_id,anchor.owner_incarnation,anchor.fencing_token)
            IS DISTINCT FROM (NEW.coordinator_id,NEW.coordinator_incarnation,NEW.fencing_token)
        OR NOT ((anchor.recovery_drain_state=0 AND
                (NEW.coordinator_id,NEW.coordinator_incarnation,NEW.fencing_token)
                    =(original.owner_id,original.owner_incarnation,original.execution_fencing_token))
            OR (anchor.recovery_drain_state=2 AND anchor.coordinator_work_exited
                AND NEW.fencing_token>original.execution_fencing_token))
        OR NEW.terminal_state NOT IN ('FAILED','CANCELLED')
        OR NOT EXISTS (SELECT 1 FROM query_state_journal q WHERE q.query_id=original.execution_anchor
            AND q.event_id=NEW.event_id AND q.state=NEW.terminal_state AND q.coordinator_id=NEW.coordinator_id
            AND q.terminal_outcome=NEW.terminal_outcome) THEN
        RAISE EXCEPTION 'allocation terminal requires exact original allocation and actual owned terminal publication';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER materialization_allocation_terminal_validate BEFORE INSERT
    ON materialization.retained_execution_terminals FOR EACH ROW
    WHEN (NEW.scope_kind='ALLOCATION_ONLY') EXECUTE FUNCTION materialization.validate_allocation_terminal();


CREATE OR REPLACE FUNCTION materialization.retained_execution_retirement_proof(
    p_execution TEXT,p_owner TEXT,p_incarnation TEXT,p_token BIGINT,p_local BOOLEAN)
RETURNS TABLE (enrolled BOOLEAN,ready BOOLEAN,admitted UUID,terminal_event UUID,retirement_kind TEXT,
    task_count BIGINT,coordinator_token BIGINT,remote_generation BIGINT,remote_converged TIMESTAMPTZ)
LANGUAGE plpgsql AS $$
DECLARE
    original materialization.retained_execution_enrollments%ROWTYPE;
    anchor execution_anchor%ROWTYPE;
    terminal materialization.retained_execution_terminals%ROWTYPE;
    remote_required BOOLEAN;
    allocation materialization.retained_read_holds%ROWTYPE;
    original_owner TEXT;
    original_incarnation TEXT;
    original_token BIGINT;
    allocation_only BOOLEAN := FALSE;
BEGIN
    enrolled := FALSE;
    ready := FALSE;
    SELECT * INTO original FROM materialization.retained_execution_enrollments e WHERE e.execution_anchor=p_execution;
    IF NOT FOUND THEN
        SELECT * INTO allocation FROM materialization.retained_read_holds h
            WHERE h.execution_anchor=p_execution AND h.role='TARGET'
                AND h.allocation_protocol='PREDISPATCH_FENCED_V1';
        IF NOT FOUND THEN RETURN NEXT; RETURN; END IF;
        enrolled := TRUE;
        admitted := allocation.attempt_id;
        allocation_only := TRUE;
        SELECT * INTO anchor FROM execution_anchor a WHERE a.execution_id=p_execution FOR SHARE;
        SELECT * INTO allocation FROM materialization.allocation_only_original(admitted);
        IF allocation.attempt_id IS NULL THEN RETURN NEXT; RETURN; END IF;
        original_owner := allocation.owner_id;
        original_incarnation := allocation.owner_incarnation;
        original_token := allocation.execution_fencing_token;
        IF anchor.coordinator_work_incarnation IS DISTINCT FROM original_incarnation THEN RETURN NEXT; RETURN; END IF;
    ELSE
        enrolled := TRUE;
        admitted := original.attempt_id;
        SELECT * INTO anchor FROM execution_anchor a WHERE a.execution_id=p_execution FOR SHARE;
        SELECT * INTO original FROM materialization.retained_execution_enrollments e WHERE e.execution_anchor=p_execution FOR UPDATE;
        original_owner := original.owner_id;
        original_incarnation := original.owner_incarnation;
        original_token := original.owner_fencing_token;
    END IF;
    IF (anchor.owner_id,anchor.owner_incarnation,anchor.fencing_token) IS DISTINCT FROM (p_owner,p_incarnation,p_token)
        OR anchor.expires_at<=clock_timestamp()
        OR anchor.coordinator_work_token IS DISTINCT FROM original_token THEN
        RETURN NEXT; RETURN;
    END IF;
    IF p_local AND anchor.recovery_drain_state=0
        AND (p_owner,p_incarnation,p_token)=(original_owner,original_incarnation,original_token) THEN
        retirement_kind := 'LOCAL';
    ELSIF NOT p_local AND anchor.recovery_drain_state=2 AND anchor.coordinator_work_exited
        AND p_token>original_token THEN
        retirement_kind := 'RECOVERED';
    ELSE RETURN NEXT; RETURN;
    END IF;
    SELECT * INTO terminal FROM materialization.retained_execution_terminals t WHERE t.attempt_id=admitted;
    IF NOT FOUND OR terminal.fencing_token>p_token
        OR allocation_only IS DISTINCT FROM (terminal.scope_kind IS NOT NULL)
        OR (allocation_only AND terminal.terminal_state NOT IN ('FAILED','CANCELLED')) THEN
        RETURN NEXT; RETURN;
    END IF;
    IF (terminal.fencing_token=original_token AND
        (terminal.coordinator_id,terminal.coordinator_incarnation) IS DISTINCT FROM (original_owner,original_incarnation))
        OR (terminal.fencing_token<>original_token AND
            (terminal.coordinator_id,terminal.coordinator_incarnation,terminal.fencing_token)
                IS DISTINCT FROM (p_owner,p_incarnation,p_token)) THEN RETURN NEXT; RETURN; END IF;
    IF EXISTS (SELECT 1 FROM materialization.retained_execution_tasks t
        WHERE t.attempt_id=admitted AND t.drained_at IS NULL)
        OR EXISTS (SELECT 1 FROM task_state_journal t WHERE t.query_id=p_execution AND t.admission_seal IS NOT NULL
            AND NOT EXISTS (SELECT 1 FROM materialization.retained_execution_tasks r
                WHERE r.issuance_event_id=t.event_id AND r.attempt_id=admitted)) THEN
        RETURN NEXT; RETURN;
    END IF;
    SELECT count(*),COALESCE(bool_or(t.remote_shuffle),FALSE) INTO task_count,remote_required
        FROM materialization.retained_execution_tasks t WHERE t.attempt_id=admitted;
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
        OR remote_generation<original_token OR remote_generation>p_token) THEN RETURN NEXT; RETURN; END IF;
    terminal_event := terminal.event_id;
    coordinator_token := anchor.coordinator_work_token;
    ready := TRUE;
    RETURN NEXT;
END $$;

CREATE OR REPLACE FUNCTION materialization.validate_retained_execution_drain_receipt()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    original materialization.retained_execution_enrollments%ROWTYPE;
    terminal materialization.retained_execution_terminals%ROWTYPE;
    allocation materialization.retained_read_holds%ROWTYPE;
    original_owner TEXT;
    original_incarnation TEXT;
    original_token BIGINT;
BEGIN
    IF NEW.scope_kind='ALLOCATION_ONLY' THEN
        SELECT * INTO allocation FROM materialization.allocation_only_original(NEW.attempt_id);
        IF allocation.attempt_id IS NULL OR NEW.task_count<>0 THEN
            RAISE EXCEPTION 'allocation-only drain requires the original positively held scope and zero execution history';
        END IF;
        original_owner := allocation.owner_id;
        original_incarnation := allocation.owner_incarnation;
        original_token := allocation.execution_fencing_token;
    ELSE
        SELECT * INTO original FROM materialization.retained_execution_enrollments e WHERE e.attempt_id=NEW.attempt_id;
        IF NOT FOUND THEN RAISE EXCEPTION 'retained drain requires original admitted enrollment'; END IF;
        original_owner := original.owner_id;
        original_incarnation := original.owner_incarnation;
        original_token := original.owner_fencing_token;
    END IF;
    SELECT * INTO terminal FROM materialization.retained_execution_terminals t WHERE t.attempt_id=NEW.attempt_id;
    IF NOT FOUND OR terminal.event_id<>NEW.terminal_event_id
        OR terminal.scope_kind IS DISTINCT FROM NEW.scope_kind
        OR (NEW.scope_kind='ALLOCATION_ONLY' AND terminal.terminal_state NOT IN ('FAILED','CANCELLED'))
        OR terminal.fencing_token>NEW.retirement_fencing_token
        OR NEW.coordinator_work_token<>original_token
        OR NOT ((NEW.retirement_kind='LOCAL' AND
                (NEW.retirement_owner,NEW.retirement_incarnation,NEW.retirement_fencing_token)
                    = (original_owner,original_incarnation,original_token))
            OR (NEW.retirement_kind='RECOVERED' AND NEW.retirement_fencing_token>original_token))
        OR NEW.task_count<>(SELECT count(*) FROM materialization.retained_execution_tasks t
            WHERE t.attempt_id=NEW.attempt_id)
        OR EXISTS (SELECT 1 FROM materialization.retained_execution_tasks t WHERE t.attempt_id=NEW.attempt_id
            AND t.drained_at IS NULL)
        OR (NEW.remote_revocation_generation IS NULL AND EXISTS (SELECT 1 FROM materialization.retained_execution_tasks t
            WHERE t.attempt_id=NEW.attempt_id AND t.remote_shuffle))
        OR (NEW.remote_revocation_generation IS NOT NULL AND
            (NEW.remote_revocation_generation<original_token
                OR NEW.remote_revocation_generation>NEW.retirement_fencing_token)) THEN
        RAISE EXCEPTION 'retained execution receipt differs from its original terminal and complete positive task evidence';
    END IF;
    RETURN NEW;
END $$;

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
    IF NOT FOUND OR attempt.state NOT IN ('PUBLISHED','FAILED','ABANDONED','SUPERSEDED')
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
        IF attempt.state NOT IN ('FAILED','ABANDONED','SUPERSEDED')
            OR allocation.attempt_id IS NULL OR drained.task_count<>0
            OR (allocation.execution_anchor,allocation.owner_id,allocation.owner_incarnation,
                allocation.execution_fencing_token,allocation.control_epoch)
                IS DISTINCT FROM (original.execution_anchor,original.owner_id,original.owner_incarnation,
                    original.execution_fencing_token,original.control_epoch) THEN
            RAISE EXCEPTION 'allocation-only release requires original positively held allocation and settled nonpublished attempt';
        END IF;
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
