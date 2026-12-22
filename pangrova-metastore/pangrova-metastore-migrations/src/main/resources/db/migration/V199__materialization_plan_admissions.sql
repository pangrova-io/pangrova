-- Private, pre-dispatch evidence extending an immutable materialization attempt.
-- The existing attempt/capability/anchor remain the only lifecycle authorities.
-- Do not backfill legacy rows from a live table, a compact commit, or a later plan.
CREATE TABLE materialization.attempt_plan_admissions (
    attempt_id UUID PRIMARY KEY REFERENCES materialization.attempts (attempt_id),
    execution_anchor VARCHAR(128) NOT NULL UNIQUE,
    owner_id VARCHAR(128) NOT NULL,
    owner_incarnation VARCHAR(64) NOT NULL,
    execution_fencing_token BIGINT NOT NULL CHECK (execution_fencing_token > 0),
    strategy_plan_sha256 CHAR(64) NOT NULL CHECK (strategy_plan_sha256 ~ '^[0-9a-f]{64}$'),
    affected_membership_sha256 CHAR(64) CHECK (affected_membership_sha256 ~ '^[0-9a-f]{64}$'),
    read_plan_sha256 CHAR(64) NOT NULL CHECK (read_plan_sha256 ~ '^[0-9a-f]{64}$'),
    read_scope BYTEA NOT NULL CHECK (octet_length(read_scope) BETWEEN 1 AND 65536),
    read_scope_sha256 CHAR(64) NOT NULL CHECK (read_scope_sha256 = encode(sha256(read_scope), 'hex')),
    source_vector_hash CHAR(64) NOT NULL CHECK (source_vector_hash ~ '^[0-9a-f]{64}$'),
    base_read_snapshot BIGINT CHECK (base_read_snapshot > 0),
    base_catalog_sha256 CHAR(64) CHECK (base_catalog_sha256 ~ '^[0-9a-f]{64}$'),
    base_table_uuid UUID,
    base_location TEXT CHECK (octet_length(base_location) BETWEEN 1 AND 8192),
    base_schema_sha256 CHAR(64) CHECK (base_schema_sha256 ~ '^[0-9a-f]{64}$'),
    output_catalog_sha256 CHAR(64) NOT NULL CHECK (output_catalog_sha256 ~ '^[0-9a-f]{64}$'),
    output_table_uuid UUID NOT NULL,
    output_location TEXT NOT NULL CHECK (octet_length(output_location) BETWEEN 1 AND 8192),
    output_schema_sha256 CHAR(64) NOT NULL CHECK (output_schema_sha256 ~ '^[0-9a-f]{64}$'),
    output_handle_sha256 CHAR(64) NOT NULL CHECK (output_handle_sha256 ~ '^[0-9a-f]{64}$'),
    authorization_sha256 CHAR(64) NOT NULL CHECK (authorization_sha256 ~ '^[0-9a-f]{64}$'),
    admitted_at TIMESTAMPTZ(6) NOT NULL DEFAULT clock_timestamp(),
    CHECK ((affected_membership_sha256 IS NULL AND base_read_snapshot IS NULL
                AND base_catalog_sha256 IS NULL AND base_table_uuid IS NULL
                AND base_location IS NULL AND base_schema_sha256 IS NULL)
            OR (affected_membership_sha256 IS NOT NULL AND base_read_snapshot IS NOT NULL
                AND base_catalog_sha256 IS NOT NULL AND base_table_uuid IS NOT NULL
                AND base_location IS NOT NULL AND base_schema_sha256 IS NOT NULL))
);
CREATE INDEX materialization_attempts_execution_anchor ON materialization.attempts (execution_anchor);
ALTER TABLE materialization.native_commit_capture ADD COLUMN plan_admission_id UUID
    REFERENCES materialization.attempt_plan_admissions (attempt_id);

CREATE FUNCTION materialization.validate_plan_admission()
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
CREATE TRIGGER materialization_plan_admission_identity BEFORE INSERT ON materialization.attempt_plan_admissions
    FOR EACH ROW EXECUTE FUNCTION materialization.validate_plan_admission();
CREATE TRIGGER materialization_plan_admission_immutable BEFORE UPDATE OR DELETE ON materialization.attempt_plan_admissions
    FOR EACH ROW EXECUTE FUNCTION materialization.reject_append_only_mutation();

-- A matching redo record is necessary, not sufficient, for publication. Ordinary writes and
-- pre-existing full/other refresh strategies are unchanged. Aborts never manufacture evidence.
CREATE FUNCTION materialization.require_admitted_write()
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
                    AND a.refresh_kind = 'INCREMENTAL_AFFECTED_KEY') THEN
            RAISE EXCEPTION 'qualified materialization write must target its exact reserved candidate';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO admitted FROM materialization.attempt_plan_admissions a WHERE a.attempt_id = attempt.attempt_id;
    IF NOT FOUND THEN
        IF attempt.refresh_kind = 'INCREMENTAL_AFFECTED_KEY' THEN
            RAISE EXCEPTION 'affected-key write requires original plan admission';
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
CREATE TRIGGER materialization_require_admitted_write BEFORE INSERT OR UPDATE ON write_commit_journal
    FOR EACH ROW EXECUTE FUNCTION materialization.require_admitted_write();

-- Extend only the existing atomic commit-capture path. No synthetic or later backfill.
CREATE OR REPLACE FUNCTION materialization.capture_native_commit()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    admission UUID;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM materialization.attempts a WHERE a.execution_anchor = NEW.query_id) THEN
        RETURN NEW;
    END IF;
    IF NEW.published_version IS NULL OR NEW.manifest_sha256 IS NULL
            OR NEW.tenant_id IS NULL OR NEW.principal IS NULL THEN
        RAISE EXCEPTION 'materialization commit requires authenticated publication evidence';
    END IF;
    SELECT a.attempt_id INTO admission FROM materialization.attempt_plan_admissions a
        WHERE a.execution_anchor = NEW.query_id;
    INSERT INTO materialization.native_commit_capture (query_id, tenant_id, catalog_name,
        table_name, commit_fingerprint, principal, owner_id, owner_incarnation,
        execution_fencing_token, published_version, manifest_sha256, committed_at, plan_admission_id)
    VALUES (NEW.query_id, NEW.tenant_id, NEW.catalog_name, NEW.table_name,
        NEW.commit_fingerprint, NEW.principal, NEW.owner_id, NEW.owner_incarnation,
        NEW.execution_fencing_token, NEW.published_version, NEW.manifest_sha256,
        clock_timestamp(), admission)
    ON CONFLICT (query_id) DO NOTHING;
    IF admission IS NOT NULL AND NOT EXISTS (SELECT 1 FROM materialization.native_commit_capture c
            WHERE c.query_id = NEW.query_id
                AND (c.plan_admission_id, c.tenant_id, c.catalog_name, c.table_name, c.commit_fingerprint,
                    c.principal, c.owner_id, c.owner_incarnation, c.execution_fencing_token,
                    c.published_version, c.manifest_sha256)
                    IS NOT DISTINCT FROM (admission, NEW.tenant_id, NEW.catalog_name, NEW.table_name,
                    NEW.commit_fingerprint, NEW.principal, NEW.owner_id, NEW.owner_incarnation,
                    NEW.execution_fencing_token, NEW.published_version, NEW.manifest_sha256)) THEN
        RAISE EXCEPTION 'materialization capture differs from original admitted publication';
    END IF;
    RETURN NEW;
END $$;

CREATE FUNCTION materialization.require_admitted_commit_evidence()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM materialization.attempts a WHERE a.attempt_id = NEW.attempt_id
            AND (a.refresh_kind = 'INCREMENTAL_AFFECTED_KEY' OR EXISTS (
                SELECT 1 FROM materialization.attempt_plan_admissions p WHERE p.attempt_id = a.attempt_id)))
            AND NOT EXISTS (SELECT 1 FROM materialization.native_commit_capture c
                WHERE c.plan_admission_id = NEW.attempt_id AND c.commit_fingerprint = NEW.commit_fingerprint) THEN
        RAISE EXCEPTION 'qualified materialization evidence requires the original admitted commit capture';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER materialization_require_admitted_commit_evidence BEFORE INSERT ON materialization.commit_evidence
    FOR EACH ROW EXECUTE FUNCTION materialization.require_admitted_commit_evidence();
