-- Private exact retained-input cohort. Legacy source_pins are not reinterpreted,
-- and their attempt-owned SDK tags cannot name these role-owned holds.
-- There is deliberately no release state until durable drain/retirement proof exists.
CREATE TABLE materialization.retained_read_holds (
    attempt_id UUID NOT NULL REFERENCES materialization.attempts (attempt_id),
    role VARCHAR(16) NOT NULL CHECK (role IN ('TARGET', 'BEFORE', 'BASE_PHYSICAL')),
    execution_anchor VARCHAR(128) NOT NULL,
    owner_id VARCHAR(128) NOT NULL,
    owner_incarnation VARCHAR(64) NOT NULL,
    execution_fencing_token BIGINT NOT NULL CHECK (execution_fencing_token > 0),
    control_epoch BIGINT NOT NULL CHECK (control_epoch > 0),
    base_generation_id UUID NOT NULL REFERENCES materialization.generations (generation_id),
    base_producing_attempt_id UUID NOT NULL REFERENCES materialization.attempt_plan_admissions (attempt_id),
    connector_id VARCHAR(64) NOT NULL CHECK (connector_id = 'iceberg'),
    catalog_name VARCHAR(255) NOT NULL,
    schema_name VARCHAR(255) NOT NULL,
    table_name VARCHAR(255) NOT NULL,
    snapshot_token TEXT NOT NULL CHECK (octet_length(snapshot_token) BETWEEN 1 AND 8192),
    schema_fingerprint VARCHAR(255) NOT NULL,
    policy_fingerprint VARCHAR(255) NOT NULL,
    observed_at VARCHAR(40) NOT NULL,
    selected_snapshot BIGINT NOT NULL CHECK (selected_snapshot > 0),
    source_identity TEXT NOT NULL CHECK (octet_length(source_identity) BETWEEN 1 AND 8192),
    catalog_sha256 CHAR(64) NOT NULL CHECK (catalog_sha256 ~ '^[0-9a-f]{64}$'),
    table_uuid UUID NOT NULL,
    table_location TEXT NOT NULL CHECK (octet_length(table_location) BETWEEN 1 AND 8192),
    physical_schema_sha256 CHAR(64) NOT NULL CHECK (physical_schema_sha256 ~ '^[0-9a-f]{64}$'),
    pin_owner VARCHAR(128) NOT NULL UNIQUE,
    state VARCHAR(16) NOT NULL DEFAULT 'RESERVED' CHECK (state IN ('RESERVED', 'ACQUIRING', 'HELD')),
    created_at TIMESTAMPTZ(6) NOT NULL DEFAULT clock_timestamp(),
    acquiring_at TIMESTAMPTZ(6),
    held_at TIMESTAMPTZ(6),
    receipt_source_identity TEXT,
    PRIMARY KEY (attempt_id, role),
    CHECK (pin_owner = 'materialization-retained-v1:' || attempt_id::text || ':' || role),
    CHECK ((state = 'RESERVED' AND acquiring_at IS NULL AND held_at IS NULL AND receipt_source_identity IS NULL)
        OR (state = 'ACQUIRING' AND acquiring_at IS NOT NULL AND held_at IS NULL AND receipt_source_identity IS NULL)
        OR (state = 'HELD' AND acquiring_at IS NOT NULL AND held_at IS NOT NULL
            AND receipt_source_identity IS NOT NULL AND receipt_source_identity = source_identity)),
    CHECK (acquiring_at IS NULL OR acquiring_at >= created_at),
    CHECK (held_at IS NULL OR held_at >= acquiring_at)
);
CREATE INDEX materialization_retained_read_holds_base
    ON materialization.retained_read_holds (base_generation_id) WHERE role = 'BASE_PHYSICAL';

-- Preserve the existing owner-first lock order. Only the original live ordinary
-- coordinator may acquire new physical evidence; a receipt remains historical after expiry.
CREATE FUNCTION materialization.require_retained_read_owner(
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
            OR attempt.state <> 'BUILDING' OR attempt.refresh_kind <> 'INCREMENTAL_AFFECTED_KEY'
            OR attempt.requesting_principal <> attempt.definer_principal
            OR attempt.lease_expires_at <= clock_timestamp()
            OR (SELECT count(*) FROM materialization.attempts a WHERE a.execution_anchor = p_anchor) <> 1 THEN
        RAISE EXCEPTION 'retained read hold requires the original building affected-key attempt';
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

CREATE FUNCTION materialization.validate_retained_read_hold()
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
                NEW.physical_schema_sha256, NEW.pin_owner, NEW.created_at)
            IS DISTINCT FROM
            (OLD.attempt_id, OLD.role, OLD.execution_anchor, OLD.owner_id, OLD.owner_incarnation,
                OLD.execution_fencing_token, OLD.control_epoch, OLD.base_generation_id, OLD.base_producing_attempt_id,
                OLD.connector_id, OLD.catalog_name, OLD.schema_name, OLD.table_name, OLD.snapshot_token,
                OLD.schema_fingerprint, OLD.policy_fingerprint, OLD.observed_at, OLD.selected_snapshot,
                OLD.source_identity, OLD.catalog_sha256, OLD.table_uuid, OLD.table_location,
                OLD.physical_schema_sha256, OLD.pin_owner, OLD.created_at) THEN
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

CREATE TRIGGER materialization_retained_read_hold_identity
    BEFORE INSERT OR UPDATE OR DELETE ON materialization.retained_read_holds
    FOR EACH ROW EXECUTE FUNCTION materialization.validate_retained_read_hold();

CREATE FUNCTION materialization.protect_retained_read_base()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.role = 'BASE_PHYSICAL' THEN
        -- Compatibility fence for old collectors: the real existing reader is
        -- now a non-expiring hold, not a fabricated reader or renewed lease.
        UPDATE materialization.reader_pins SET expires_at = 'infinity'::timestamptz
            WHERE generation_id = NEW.base_generation_id AND reader_kind = 'REFRESH_ATTEMPT'
                AND reader_id = NEW.attempt_id::text AND owner = 'materialization-attempt:' || NEW.attempt_id::text;
        IF NOT FOUND THEN RAISE EXCEPTION 'retained base reader disappeared'; END IF;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER materialization_retained_read_base_protection
    AFTER INSERT ON materialization.retained_read_holds
    FOR EACH ROW EXECUTE FUNCTION materialization.protect_retained_read_base();

CREATE FUNCTION materialization.preserve_retained_read_reader()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.reader_kind = 'REFRESH_ATTEMPT' AND EXISTS (
        SELECT 1 FROM materialization.retained_read_holds h WHERE h.role = 'BASE_PHYSICAL'
            AND h.base_generation_id = OLD.generation_id AND h.attempt_id::text = OLD.reader_id) THEN
        -- Old settlement/purge may still delete unrelated readers in the same
        -- statement. Only this exact protected row must survive.
        RETURN NULL;
    END IF;
    RETURN OLD;
END $$;
CREATE TRIGGER materialization_retained_read_reader_protection
    BEFORE DELETE ON materialization.reader_pins
    FOR EACH ROW EXECUTE FUNCTION materialization.preserve_retained_read_reader();

CREATE FUNCTION materialization.require_complete_retained_read_set()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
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
CREATE CONSTRAINT TRIGGER materialization_retained_read_complete
    AFTER INSERT ON materialization.retained_read_holds DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION materialization.require_complete_retained_read_set();
