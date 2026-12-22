-- Reuse the existing ordinary attempt and source-pin relationships. Historical
-- ACQUIRED rows describe planned targets, not verified external acquisitions.
-- This storage-only step does not qualify any new execution or release path.
ALTER TABLE materialization.source_pins
    ADD COLUMN endpoint_role VARCHAR(16) NOT NULL DEFAULT 'TARGET',
    ADD COLUMN evidence_contract SMALLINT NOT NULL DEFAULT 0,
    ADD COLUMN selected_hold BYTEA,
    ADD COLUMN acquired_hold BYTEA,
    ADD COLUMN release_observation BYTEA;

ALTER TABLE materialization.source_pins
    DROP CONSTRAINT source_pins_pkey,
    ADD PRIMARY KEY (attempt_id, connector_id, catalog_name, schema_name, table_name, endpoint_role),
    ADD CONSTRAINT ordinary_source_hold_evidence_shape CHECK (
        endpoint_role IN ('TARGET', 'BEFORE')
        AND (
            (evidence_contract = 0 AND endpoint_role = 'TARGET'
                AND selected_hold IS NULL AND acquired_hold IS NULL AND release_observation IS NULL)
            OR (evidence_contract = 1 AND state = 'ACQUIRED'
                AND selected_hold IS NOT NULL AND octet_length(selected_hold) BETWEEN 1 AND 16384
                AND (acquired_hold IS NULL OR octet_length(acquired_hold) BETWEEN 1 AND 16384)
                AND release_observation IS NULL)
        ));

-- The original retirement owner must produce this evidence in the same
-- positive retirement transaction. Until that consumption is qualified,
-- the reserved evidence column must remain empty, not inferred from expiry.
ALTER TABLE materialization.attempts
    ADD COLUMN ordinary_source_hold_drain_receipt BYTEA,
    ADD CONSTRAINT ordinary_source_hold_drain_not_admitted
        CHECK (ordinary_source_hold_drain_receipt IS NULL);

COMMENT ON COLUMN materialization.source_pins.evidence_contract IS
    '0: original planned target; 1: bounded original physical selection and acquisition evidence, not execution qualification';
COMMENT ON COLUMN materialization.source_pins.selected_hold IS
    'Immutable original physical selection evidence, stored before SDK acquisition';
COMMENT ON COLUMN materialization.source_pins.acquired_hold IS
    'First positive observation of the original physical hold; NULL never proves acquisition';
COMMENT ON COLUMN materialization.source_pins.release_observation IS
    'Reserved for the independently qualified original positive release consumer; not admitted by this migration';
COMMENT ON COLUMN materialization.attempts.ordinary_source_hold_drain_receipt IS
    'Reserved for actual original ordinary execution retirement evidence; not admitted by this migration';

CREATE OR REPLACE FUNCTION materialization.validate_source_pin()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.state <> 'ACQUIRED' THEN
            RAISE EXCEPTION 'source pins must be acquired before release';
        END IF;
        IF NOT EXISTS (SELECT 1 FROM materialization.attempts a
                WHERE a.attempt_id = NEW.attempt_id AND a.state IN ('PREPARING', 'BUILDING')) THEN
            RAISE EXCEPTION 'source pin must belong to an active attempt';
        END IF;
        -- First reserve the original selected member; actual SDK acquisition is separate evidence.
        IF NEW.evidence_contract = 1 AND NEW.acquired_hold IS NOT NULL THEN
            RAISE EXCEPTION 'ordinary source hold must be selected before acquisition observation';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'source pins are retained as attempt history';
    END IF;
    IF (NEW.attempt_id, NEW.connector_id, NEW.catalog_name, NEW.schema_name, NEW.table_name,
            NEW.snapshot_token, NEW.schema_fingerprint, NEW.policy_fingerprint,
            NEW.observed_at, NEW.expires_at, NEW.endpoint_role, NEW.evidence_contract,
            NEW.selected_hold) IS DISTINCT FROM
       (OLD.attempt_id, OLD.connector_id, OLD.catalog_name, OLD.schema_name, OLD.table_name,
            OLD.snapshot_token, OLD.schema_fingerprint, OLD.policy_fingerprint,
            OLD.observed_at, OLD.expires_at, OLD.endpoint_role, OLD.evidence_contract,
            OLD.selected_hold) THEN
        RAISE EXCEPTION 'source pin identity is immutable';
    END IF;
    IF OLD.evidence_contract = 1 THEN
        -- No production dispatch, drain or release for this new evidence contract is enabled.
        -- Only the first observed acquisition may be appended; its identity cannot be replaced.
        IF OLD.state <> 'ACQUIRED' OR NEW.state IS DISTINCT FROM OLD.state
                OR OLD.acquired_hold IS NOT NULL OR NEW.acquired_hold IS NULL THEN
            RAISE EXCEPTION 'ordinary source hold permits only its first acquisition observation';
        END IF;
        RETURN NEW;
    END IF;
    IF OLD.state <> 'ACQUIRED' OR NEW.state NOT IN ('RELEASED', 'EXPIRED') THEN
        RAISE EXCEPTION 'source pin can only move from ACQUIRED to RELEASED or EXPIRED';
    END IF;
    RETURN NEW;
END $$;

-- Keep the latest V230 admission unchanged for the existing target cohort.
-- The new evidence and BEFORE roles cannot participate in that existing gate.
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
            AND p.endpoint_role = 'TARGET' AND p.evidence_contract = 0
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
