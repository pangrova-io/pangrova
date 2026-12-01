-- Extend the existing retained input authority to single-source exact FULL.
-- Existing three-role reservations and all original receipts are untouched.
-- FULL reserves a TARGET-only set before provider I/O; no duplicate ordinary pin.
ALTER TABLE materialization.retained_read_holds
    ALTER COLUMN base_generation_id DROP NOT NULL,
    ALTER COLUMN base_producing_attempt_id DROP NOT NULL,
    ADD COLUMN read_relation_key TEXT CHECK (octet_length(read_relation_key) BETWEEN 1 AND 2048),
    ADD CONSTRAINT materialization_retained_read_base_shape
        CHECK ((base_generation_id IS NOT NULL AND base_producing_attempt_id IS NOT NULL AND read_relation_key IS NULL)
            OR (base_generation_id IS NULL AND base_producing_attempt_id IS NULL AND role='TARGET'
                AND read_relation_key IS NOT NULL AND btrim(read_relation_key)<>''));

CREATE OR REPLACE FUNCTION materialization.require_retained_read_owner(
    p_attempt UUID, p_anchor VARCHAR, p_owner VARCHAR, p_incarnation VARCHAR, p_fence BIGINT, p_epoch BIGINT)
RETURNS materialization.attempts LANGUAGE plpgsql AS $$
DECLARE
    anchor execution_anchor%ROWTYPE;
    attempt materialization.attempts%ROWTYPE;
    capability materialization.write_capabilities%ROWTYPE;
    leader distributed_lease%ROWTYPE;
BEGIN
    SELECT * INTO anchor FROM execution_anchor WHERE execution_id = p_anchor FOR SHARE;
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
                OR (attempt.refresh_kind='INCREMENTAL_AFFECTED_KEY' AND attempt.base_generation_id IS NOT NULL))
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
    RETURN attempt;
END $$;

CREATE OR REPLACE FUNCTION materialization.validate_retained_read_hold()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    attempt materialization.attempts%ROWTYPE;
    base materialization.generations%ROWTYPE;
    vector JSONB;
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
                NEW.physical_schema_sha256, NEW.pin_owner, NEW.read_relation_key, NEW.created_at)
            IS DISTINCT FROM
            (OLD.attempt_id, OLD.role, OLD.execution_anchor, OLD.owner_id, OLD.owner_incarnation,
                OLD.execution_fencing_token, OLD.control_epoch, OLD.base_generation_id, OLD.base_producing_attempt_id,
                OLD.connector_id, OLD.catalog_name, OLD.schema_name, OLD.table_name, OLD.snapshot_token,
                OLD.schema_fingerprint, OLD.policy_fingerprint, OLD.observed_at, OLD.selected_snapshot,
                OLD.source_identity, OLD.catalog_sha256, OLD.table_uuid, OLD.table_location,
                OLD.physical_schema_sha256, OLD.pin_owner, OLD.read_relation_key, OLD.created_at) THEN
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
    NEW.created_at := clock_timestamp();
    RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION materialization.require_complete_retained_read_set()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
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
    RETURN NEW;
END $$;

-- Exact v1 canonical singleton scope, including the original planner key, not a
-- separately normalized SQL name. Existing three-role receipts are untouched.
CREATE FUNCTION materialization.full_retained_read_scope_matches(
    p_scope BYTEA, p_relation TEXT, p_snapshot BIGINT, p_identity TEXT, p_catalog TEXT)
RETURNS BOOLEAN LANGUAGE SQL IMMUTABLE STRICT AS $$
    SELECT p_scope = int4send(octet_length(convert_to('materialization-read-scope-v1','UTF8')))
        || convert_to('materialization-read-scope-v1','UTF8') || int4send(1)
        || int4send(octet_length(convert_to(p_relation,'UTF8'))) || convert_to(p_relation,'UTF8')
        || int8send(p_snapshot)
        || int4send(octet_length(convert_to(p_identity,'UTF8'))) || convert_to(p_identity,'UTF8')
        || int4send(octet_length(convert_to(p_catalog,'UTF8'))) || convert_to(p_catalog,'UTF8')
$$;

CREATE OR REPLACE FUNCTION materialization.validate_plan_admission()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    anchor execution_anchor%ROWTYPE;
    attempt materialization.attempts%ROWTYPE;
    capability materialization.write_capabilities%ROWTYPE;
    leader distributed_lease%ROWTYPE;
BEGIN
    -- Lock order agrees with the write journal's existing owner-first finalization.
    SELECT * INTO anchor FROM execution_anchor WHERE execution_id = NEW.execution_anchor FOR SHARE;
    SELECT * INTO attempt FROM materialization.attempts a WHERE a.attempt_id = NEW.attempt_id FOR UPDATE;
    IF NOT FOUND OR attempt.execution_anchor <> NEW.execution_anchor THEN
        RAISE EXCEPTION 'plan admission requires the exact reserved attempt and anchor';
    END IF;
    -- A retry observes immutable prior evidence; the store must compare the entire receipt.
    -- ON CONFLICT never mutates it. No new admission can follow redo admission or retirement.
    IF EXISTS (SELECT 1 FROM materialization.attempt_plan_admissions a WHERE a.attempt_id = NEW.attempt_id) THEN
        RETURN NEW;
    END IF;
    IF attempt.state <> 'BUILDING' OR attempt.refresh_kind NOT IN ('FULL', 'INCREMENTAL_AFFECTED_KEY')
            OR attempt.source_vector_hash <> NEW.source_vector_hash
            OR (attempt.refresh_kind = 'INCREMENTAL_AFFECTED_KEY') <> (NEW.affected_membership_sha256 IS NOT NULL)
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
    IF attempt.refresh_kind = 'INCREMENTAL_AFFECTED_KEY' THEN
        PERFORM 1 FROM materialization.reader_pins p WHERE p.generation_id = attempt.base_generation_id
            AND p.reader_kind = 'REFRESH_ATTEMPT' AND p.reader_id = attempt.attempt_id::text
            AND p.owner = 'materialization-attempt:' || attempt.attempt_id::text
            AND p.expires_at > clock_timestamp() FOR SHARE;
        IF NOT FOUND THEN RAISE EXCEPTION 'affected-key admission requires its live base-generation hold'; END IF;
    END IF;
    IF EXISTS (SELECT 1 FROM write_commit_journal j WHERE j.query_id = NEW.execution_anchor)
            OR EXISTS (SELECT 1 FROM write_commit_receipts r WHERE r.query_id = NEW.execution_anchor)
            OR EXISTS (SELECT 1 FROM materialization.native_commit_capture c WHERE c.query_id = NEW.execution_anchor) THEN
        RAISE EXCEPTION 'plan admission must precede the original write intent';
    END IF;
    IF attempt.refresh_kind = 'INCREMENTAL_AFFECTED_KEY' AND NOT EXISTS (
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
        RAISE EXCEPTION 'affected-key admission requires a previously admitted published base; full rebase required';
    END IF;
    NEW.admitted_at := clock_timestamp();
    RETURN NEW;
END $$;

-- Retained FULL uses the same mandatory original admission before non-aborted
-- redo and positive commit capture. The existing ordinary/abort paths remain.
CREATE OR REPLACE FUNCTION materialization.require_admitted_write()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    attempt materialization.attempts%ROWTYPE;
    admitted materialization.attempt_plan_admissions%ROWTYPE;
    anchor execution_anchor%ROWTYPE;
BEGIN
    IF NEW.state = 'ABORTED' OR NOT EXISTS (SELECT 1 FROM materialization.attempts a
            WHERE a.execution_anchor = NEW.query_id) THEN
        RETURN NEW;
    END IF;
    SELECT * INTO anchor FROM execution_anchor WHERE execution_id = NEW.query_id FOR SHARE;
    SELECT * INTO attempt FROM materialization.attempts a WHERE a.execution_anchor = NEW.query_id
        AND a.candidate_catalog = NEW.catalog_name
        AND a.candidate_schema || '.' || a.candidate_table = NEW.table_name FOR UPDATE;
    IF NOT FOUND THEN
        IF EXISTS (SELECT 1 FROM materialization.attempt_plan_admissions a WHERE a.execution_anchor = NEW.query_id)
                OR EXISTS (SELECT 1 FROM materialization.attempts a WHERE a.execution_anchor = NEW.query_id
                    AND (a.refresh_kind = 'INCREMENTAL_AFFECTED_KEY' OR EXISTS (
                        SELECT 1 FROM materialization.retained_read_holds h WHERE h.attempt_id=a.attempt_id))) THEN
            RAISE EXCEPTION 'qualified materialization write must target its exact reserved candidate';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO admitted FROM materialization.attempt_plan_admissions a WHERE a.attempt_id = attempt.attempt_id;
    IF NOT FOUND THEN
        IF attempt.refresh_kind = 'INCREMENTAL_AFFECTED_KEY' THEN
            RAISE EXCEPTION 'affected-key write requires original plan admission';
        ELSIF EXISTS (SELECT 1 FROM materialization.retained_read_holds h WHERE h.attempt_id=attempt.attempt_id) THEN
            RAISE EXCEPTION 'retained write requires original plan admission';
        END IF;
        RETURN NEW;
    END IF;
    IF (admitted.execution_anchor, admitted.owner_id, admitted.owner_incarnation, admitted.execution_fencing_token,
            attempt.tenant_id, attempt.requesting_principal)
            IS DISTINCT FROM (NEW.query_id, NEW.owner_id, NEW.owner_incarnation, NEW.execution_fencing_token,
            NEW.tenant_id, NEW.principal)
            OR NEW.write_mode IS DISTINCT FROM 'INSERT' OR NEW.base_snapshot_id IS DISTINCT FROM -1
            OR NEW.copy_claim_key IS NOT NULL OR NEW.cdc_stream_id IS NOT NULL
            OR admitted.output_handle_sha256 IS DISTINCT FROM encode(sha256(NEW.write_output_binding), 'hex')
            OR admitted.authorization_sha256 IS DISTINCT FROM encode(sha256(NEW.deferred_authorization_scope), 'hex') THEN
        RAISE EXCEPTION 'materialization redo differs from original plan admission';
    END IF;
    IF TG_OP = 'INSERT' AND (NEW.state <> 'PENDING' OR attempt.state <> 'BUILDING'
            OR (anchor.owner_id, anchor.owner_incarnation, anchor.fencing_token)
                IS DISTINCT FROM (admitted.owner_id, admitted.owner_incarnation, admitted.execution_fencing_token)
            OR anchor.expires_at IS NULL OR anchor.expires_at <= clock_timestamp()
            OR attempt.lease_expires_at <= clock_timestamp()) THEN
        RAISE EXCEPTION 'original materialization write intent requires the live admitted owner';
    END IF;
    RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION materialization.require_admitted_commit_evidence()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM materialization.attempts a WHERE a.attempt_id = NEW.attempt_id
            AND (a.refresh_kind = 'INCREMENTAL_AFFECTED_KEY' OR EXISTS (
                SELECT 1 FROM materialization.attempt_plan_admissions p WHERE p.attempt_id = a.attempt_id)
                OR EXISTS (SELECT 1 FROM materialization.retained_read_holds h WHERE h.attempt_id=a.attempt_id)))
            AND NOT EXISTS (SELECT 1 FROM materialization.native_commit_capture c
                WHERE c.plan_admission_id = NEW.attempt_id AND c.commit_fingerprint = NEW.commit_fingerprint) THEN
        RAISE EXCEPTION 'qualified materialization evidence requires the original admitted commit capture';
    END IF;
    RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION materialization.enroll_retained_execution()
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
    IF anchor.recovery_drain_state<>0 OR anchor.coordinator_work_token IS DISTINCT FROM NEW.execution_fencing_token
        OR anchor.coordinator_work_exited OR anchor.expires_at<=clock_timestamp()
        OR (anchor.owner_id,anchor.owner_incarnation,anchor.fencing_token)
            IS DISTINCT FROM (NEW.owner_id,NEW.owner_incarnation,NEW.execution_fencing_token)
        OR (SELECT count(*) FROM materialization.retained_read_holds h WHERE h.attempt_id=NEW.attempt_id
            AND h.state='HELD' AND (h.execution_anchor,h.owner_id,h.owner_incarnation,h.execution_fencing_token,
                h.control_epoch)
                = (NEW.execution_anchor,NEW.owner_id,NEW.owner_incarnation,NEW.execution_fencing_token,
                    attempt.control_epoch)
            AND h.base_generation_id IS NOT DISTINCT FROM attempt.base_generation_id)
            <> (CASE WHEN attempt.refresh_kind='FULL' THEN 1 ELSE 3 END) THEN
        RAISE EXCEPTION 'retained execution requires all original held roles and live coordinator work';
    END IF;
    IF attempt.refresh_kind='FULL' THEN
        IF NEW.affected_membership_sha256 IS NOT NULL
            OR NOT EXISTS (SELECT 1 FROM materialization.retained_read_holds h
                WHERE h.attempt_id=NEW.attempt_id AND h.role='TARGET'
                    AND materialization.full_retained_read_scope_matches(
                        NEW.read_scope,h.read_relation_key,h.selected_snapshot,h.source_identity,h.catalog_sha256::text)) THEN
            RAISE EXCEPTION 'full retained execution requires its original exact target';
        END IF;
    ELSIF attempt.refresh_kind='INCREMENTAL_AFFECTED_KEY' THEN
        IF NEW.affected_membership_sha256 IS NULL OR NOT EXISTS (SELECT 1 FROM materialization.retained_read_holds h
            WHERE h.attempt_id=NEW.attempt_id AND h.role='BASE_PHYSICAL'
                AND (h.selected_snapshot,h.catalog_sha256,h.table_uuid,h.table_location,h.physical_schema_sha256)
                    = (NEW.base_read_snapshot,NEW.base_catalog_sha256,NEW.base_table_uuid,NEW.base_location,
                        NEW.base_schema_sha256)) THEN
            RAISE EXCEPTION 'affected retained execution requires its original exact base';
        END IF;
    ELSE
        RAISE EXCEPTION 'unsupported original retained execution shape';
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

CREATE OR REPLACE FUNCTION materialization.require_retained_release_ready(p_attempt UUID)
RETURNS materialization.retained_read_holds LANGUAGE plpgsql AS $$
DECLARE
    attempt materialization.attempts%ROWTYPE;
    original materialization.retained_read_holds%ROWTYPE;
    enrolled materialization.retained_execution_enrollments%ROWTYPE;
    drained materialization.retained_execution_drain_receipts%ROWTYPE;
BEGIN
    SELECT * INTO attempt FROM materialization.attempts a WHERE a.attempt_id=p_attempt FOR UPDATE;
    IF NOT FOUND OR attempt.state NOT IN ('PUBLISHED','FAILED','ABANDONED','SUPERSEDED')
        OR attempt.refresh_kind NOT IN ('FULL','INCREMENTAL_AFFECTED_KEY') THEN
        RAISE EXCEPTION 'retained release requires a settled original attempt';
    END IF;
    SELECT * INTO original FROM materialization.retained_read_holds h
        WHERE h.attempt_id=p_attempt AND h.role=CASE WHEN attempt.refresh_kind='FULL' THEN 'TARGET' ELSE 'BASE_PHYSICAL' END;
    IF NOT FOUND OR original.base_generation_id IS DISTINCT FROM attempt.base_generation_id
        OR original.execution_anchor IS DISTINCT FROM attempt.execution_anchor
        OR (attempt.refresh_kind='INCREMENTAL_AFFECTED_KEY' AND NOT EXISTS (
            SELECT 1 FROM materialization.generations g WHERE g.generation_id=original.base_generation_id
                AND g.producing_attempt_id=original.base_producing_attempt_id FOR UPDATE))
        OR (SELECT count(*) FROM materialization.retained_read_holds h
            WHERE h.attempt_id=p_attempt AND h.state='HELD')
            <> (CASE WHEN attempt.refresh_kind='FULL' THEN 1 ELSE 3 END) THEN
        RAISE EXCEPTION 'retained release requires all original positively held inputs and original base when applicable';
    END IF;
    SELECT * INTO enrolled FROM materialization.retained_execution_enrollments e WHERE e.attempt_id=p_attempt;
    SELECT * INTO drained FROM materialization.retained_execution_drain_receipts d WHERE d.attempt_id=p_attempt;
    IF NOT FOUND OR enrolled.attempt_id IS NULL
        OR (enrolled.execution_anchor,enrolled.owner_id,enrolled.owner_incarnation,
            enrolled.owner_fencing_token,enrolled.control_epoch)
            IS DISTINCT FROM (original.execution_anchor,original.owner_id,original.owner_incarnation,
                original.execution_fencing_token,original.control_epoch)
        OR drained.coordinator_work_token<>original.execution_fencing_token
        OR EXISTS (SELECT 1 FROM execution_anchor a WHERE a.execution_id=original.execution_anchor)
        OR EXISTS (SELECT 1 FROM write_commit_journal j WHERE j.query_id=original.execution_anchor
                   AND j.state='PENDING') THEN
        RAISE EXCEPTION 'retained release requires exact positive retirement and resolved publication';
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

CREATE OR REPLACE FUNCTION materialization.validate_retained_read_release_completion()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    drained materialization.retained_execution_drain_receipts%ROWTYPE;
    latest TIMESTAMPTZ(6);
BEGIN
    PERFORM materialization.require_retained_release_ready(NEW.attempt_id);
    SELECT * INTO drained FROM materialization.retained_execution_drain_receipts d WHERE d.attempt_id=NEW.attempt_id;
    IF NEW.terminal_event_id IS DISTINCT FROM drained.terminal_event_id
        OR (SELECT count(*) FROM materialization.retained_read_releases r
            WHERE r.attempt_id=NEW.attempt_id AND r.state='RELEASED'
                AND r.terminal_event_id=drained.terminal_event_id)
            <> (SELECT count(*) FROM materialization.retained_read_holds h WHERE h.attempt_id=NEW.attempt_id) THEN
        RAISE EXCEPTION 'retained release completion requires all original exact connector receipts';
    END IF;
    SELECT max(r.confirmed_at) INTO latest FROM materialization.retained_read_releases r
        WHERE r.attempt_id=NEW.attempt_id;
    NEW.released_at := GREATEST(clock_timestamp(),latest);
    RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION materialization.release_retained_read_base()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM materialization.retained_read_holds h
        WHERE h.attempt_id=NEW.attempt_id AND h.role='BASE_PHYSICAL') THEN
        RETURN NEW;
    END IF;
    DELETE FROM materialization.reader_pins p USING materialization.retained_read_holds h
        WHERE h.attempt_id=NEW.attempt_id AND h.role='BASE_PHYSICAL' AND p.generation_id=h.base_generation_id
            AND p.reader_kind='REFRESH_ATTEMPT' AND p.reader_id=h.attempt_id::text
            AND p.owner='materialization-attempt:' || h.attempt_id::text
            AND p.expires_at='infinity'::timestamptz;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'original retained base reader disappeared during release';
    END IF;
    RETURN NEW;
END $$;
