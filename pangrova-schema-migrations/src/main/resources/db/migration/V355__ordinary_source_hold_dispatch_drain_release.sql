-- Ordinary FULL target evidence is now produced, drained by the original
-- positive retirement transaction and released only against that receipt.
-- This forward migration relaxes the V309 shapes and admission branch without
-- changing any published historical rows or earlier migration bytes.
ALTER TABLE materialization.source_pins DROP CONSTRAINT ordinary_source_hold_evidence_shape;
ALTER TABLE materialization.source_pins ADD CONSTRAINT ordinary_source_hold_evidence_shape CHECK (
    endpoint_role IN ('TARGET', 'BEFORE')
    AND (
        (evidence_contract = 0 AND endpoint_role = 'TARGET'
            AND selected_hold IS NULL AND acquired_hold IS NULL AND release_observation IS NULL)
        OR (evidence_contract = 1
            AND selected_hold IS NOT NULL AND octet_length(selected_hold) BETWEEN 1 AND 16384
            AND (
                (state = 'ACQUIRED'
                    AND (acquired_hold IS NULL OR octet_length(acquired_hold) BETWEEN 1 AND 16384)
                    AND release_observation IS NULL)
                OR (state = 'RELEASED'
                    AND acquired_hold IS NOT NULL AND octet_length(acquired_hold) BETWEEN 1 AND 16384
                    AND release_observation IS NOT NULL
                    AND octet_length(release_observation) BETWEEN 1 AND 16384)))));

ALTER TABLE materialization.attempts DROP CONSTRAINT ordinary_source_hold_drain_not_admitted;
ALTER TABLE materialization.attempts ADD CONSTRAINT ordinary_source_hold_drain_evidence_shape
    CHECK (ordinary_source_hold_drain_receipt IS NULL
        OR octet_length(ordinary_source_hold_drain_receipt) BETWEEN 1 AND 16384);

CREATE OR REPLACE FUNCTION materialization.validate_source_pin()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    drained materialization.attempts%ROWTYPE;
    selected_json JSONB;
    acquired_json JSONB;
    release_json JSONB;
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.state <> 'ACQUIRED' THEN
            RAISE EXCEPTION 'source pins must be acquired before release';
        END IF;
        IF NOT EXISTS (SELECT 1 FROM materialization.attempts a
                WHERE a.attempt_id = NEW.attempt_id AND a.state IN ('PREPARING', 'BUILDING')) THEN
            RAISE EXCEPTION 'source pin must belong to an active attempt';
        END IF;
        IF NEW.evidence_contract = 1 THEN
            IF NEW.acquired_hold IS NOT NULL OR NEW.release_observation IS NOT NULL THEN
                RAISE EXCEPTION 'ordinary source hold must be selected before acquisition observation';
            END IF;
            selected_json := convert_from(NEW.selected_hold, 'UTF8')::jsonb;
            IF selected_json->>'version' <> '1' OR selected_json->>'role' <> 'TARGET'
                    OR selected_json->>'attempt' <> NEW.attempt_id::text
                    OR selected_json->>'pinOwner' <> NEW.attempt_id::text
                    OR selected_json->>'connector' <> NEW.connector_id
                    OR selected_json->>'catalog' <> NEW.catalog_name
                    OR selected_json->>'schema' <> NEW.schema_name
                    OR selected_json->>'table' <> NEW.table_name
                    OR selected_json->>'snapshot' <> NEW.snapshot_token
                    OR selected_json->>'schemaFingerprint' <> NEW.schema_fingerprint
                    OR selected_json->>'policyFingerprint' <> NEW.policy_fingerprint THEN
                RAISE EXCEPTION 'ordinary source hold selection differs from its original target';
            END IF;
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
        selected_json := convert_from(OLD.selected_hold, 'UTF8')::jsonb;
        IF OLD.state = 'ACQUIRED' AND OLD.acquired_hold IS NULL THEN
            IF NEW.state IS DISTINCT FROM OLD.state OR NEW.acquired_hold IS NULL
                    OR NEW.release_observation IS NOT NULL THEN
                RAISE EXCEPTION 'ordinary source hold permits only its first acquisition observation';
            END IF;
            acquired_json := convert_from(NEW.acquired_hold, 'UTF8')::jsonb;
            IF acquired_json->>'version' <> '1'
                    OR acquired_json->>'selectionSha256' <> encode(sha256(OLD.selected_hold), 'hex')
                    OR acquired_json->>'holderReference' <> selected_json->>'holderReference'
                    OR acquired_json->>'sourceIdentity' <> selected_json->>'sourceIdentity' THEN
                RAISE EXCEPTION 'ordinary source acquisition differs from its original selection';
            END IF;
            RETURN NEW;
        END IF;
        IF OLD.state = 'ACQUIRED' AND OLD.acquired_hold IS NOT NULL THEN
            IF NEW.state <> 'RELEASED' OR NEW.acquired_hold IS DISTINCT FROM OLD.acquired_hold
                    OR NEW.release_observation IS NULL THEN
                RAISE EXCEPTION 'ordinary source hold permits only positive release after acquisition';
            END IF;
            release_json := convert_from(NEW.release_observation, 'UTF8')::jsonb;
            IF release_json->>'version' <> '1'
                    OR release_json->>'selectionSha256' <> encode(sha256(OLD.selected_hold), 'hex')
                    OR release_json->>'holderReference' <> selected_json->>'holderReference'
                    OR release_json->>'sourceIdentity' <> selected_json->>'sourceIdentity'
                    OR release_json->>'tableUuid' <> selected_json->>'tableUuid'
                    OR release_json->>'tableLocation' <> selected_json->>'tableLocation' THEN
                RAISE EXCEPTION 'ordinary source release observation differs from its original target';
            END IF;
            SELECT * INTO drained FROM materialization.attempts a
                WHERE a.attempt_id = OLD.attempt_id FOR SHARE;
            IF NOT FOUND OR drained.ordinary_source_hold_drain_receipt IS NULL THEN
                RAISE EXCEPTION 'ordinary source release requires original positive execution retirement';
            END IF;
            RETURN NEW;
        END IF;
        RAISE EXCEPTION 'ordinary source hold is already released';
    END IF;
    IF OLD.state <> 'ACQUIRED' OR NEW.state NOT IN ('RELEASED', 'EXPIRED') THEN
        RAISE EXCEPTION 'source pin can only move from ACQUIRED to RELEASED or EXPIRED';
    END IF;
    RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION materialization.validate_ordinary_source_hold_drain()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    receipt JSONB;
BEGIN
    IF NEW.ordinary_source_hold_drain_receipt IS NOT DISTINCT FROM OLD.ordinary_source_hold_drain_receipt THEN
        RETURN NEW;
    END IF;
    IF OLD.ordinary_source_hold_drain_receipt IS NOT NULL OR NEW.ordinary_source_hold_drain_receipt IS NULL THEN
        RAISE EXCEPTION 'ordinary source hold drain receipt is immutable original retirement evidence';
    END IF;
    receipt := convert_from(NEW.ordinary_source_hold_drain_receipt, 'UTF8')::jsonb;
    IF receipt->>'version' <> '1' OR receipt->>'attempt' <> NEW.attempt_id::text
            OR receipt->>'execution' <> NEW.execution_anchor THEN
        RAISE EXCEPTION 'ordinary source hold drain receipt differs from its original attempt execution';
    END IF;
    IF NEW.refresh_kind <> 'FULL' OR NEW.base_generation_id IS NOT NULL
            OR NOT EXISTS (SELECT 1 FROM materialization.source_pins p
                WHERE p.attempt_id = NEW.attempt_id AND p.endpoint_role = 'TARGET'
                    AND p.evidence_contract = 1 AND p.state = 'ACQUIRED'
                    AND p.acquired_hold IS NOT NULL) THEN
        RAISE EXCEPTION 'ordinary source hold drain requires its original acquired target evidence';
    END IF;
    RETURN NEW;
END $$;

DROP TRIGGER IF EXISTS materialization_ordinary_source_hold_drain ON materialization.attempts;
CREATE TRIGGER materialization_ordinary_source_hold_drain
    BEFORE UPDATE ON materialization.attempts
    FOR EACH ROW EXECUTE FUNCTION materialization.validate_ordinary_source_hold_drain();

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
                    AND (a.refresh_kind IN ('INCREMENTAL_AFFECTED_KEY','INCREMENTAL_CDC') OR EXISTS (
                        SELECT 1 FROM materialization.retained_read_holds h WHERE h.attempt_id=a.attempt_id))) THEN
            RAISE EXCEPTION 'qualified materialization write must target its exact reserved candidate';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO admitted FROM materialization.attempt_plan_admissions a WHERE a.attempt_id = attempt.attempt_id;
    IF NOT FOUND THEN
        IF attempt.refresh_kind IN ('INCREMENTAL_AFFECTED_KEY','INCREMENTAL_CDC') THEN
            RAISE EXCEPTION 'keyed write requires original plan admission';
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
            AND (a.refresh_kind IN ('INCREMENTAL_AFFECTED_KEY','INCREMENTAL_CDC') OR EXISTS (
                SELECT 1 FROM materialization.attempt_plan_admissions p WHERE p.attempt_id = a.attempt_id)
                OR EXISTS (SELECT 1 FROM materialization.retained_read_holds h WHERE h.attempt_id=a.attempt_id)))
            AND NOT EXISTS (SELECT 1 FROM materialization.native_commit_capture c
                WHERE c.plan_admission_id = NEW.attempt_id AND c.commit_fingerprint = NEW.commit_fingerprint) THEN
        RAISE EXCEPTION 'qualified materialization evidence requires the original admitted commit capture';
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
    SELECT * INTO anchor FROM execution_anchor WHERE execution_id = NEW.execution_anchor FOR UPDATE;
    SELECT * INTO attempt FROM materialization.attempts a WHERE a.attempt_id = NEW.attempt_id FOR UPDATE;
    IF NOT FOUND OR attempt.execution_anchor <> NEW.execution_anchor THEN
        RAISE EXCEPTION 'plan admission requires the exact reserved attempt and anchor';
    END IF;
    IF EXISTS (SELECT 1 FROM materialization.attempt_plan_admissions a WHERE a.attempt_id = NEW.attempt_id) THEN
        RETURN NEW;
    END IF;
    IF attempt.state <> 'BUILDING' OR attempt.refresh_kind NOT IN ('FULL', 'INCREMENTAL_AFFECTED_KEY','INCREMENTAL_PARTITION_REPLACE','INCREMENTAL_APPEND_ONLY','INCREMENTAL_CDC')
            OR attempt.source_vector_hash <> NEW.source_vector_hash
            OR (attempt.refresh_kind IN ('INCREMENTAL_AFFECTED_KEY','INCREMENTAL_CDC')) <> (NEW.affected_membership_sha256 IS NOT NULL)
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
            AND p.endpoint_role = 'TARGET'
            AND (p.evidence_contract = 0 OR (
                attempt.refresh_kind = 'FULL' AND attempt.base_generation_id IS NULL
                AND p.acquired_hold IS NOT NULL
                AND convert_from(p.selected_hold, 'UTF8')::jsonb->>'version' = '1'
                AND convert_from(p.selected_hold, 'UTF8')::jsonb->>'role' = 'TARGET'
                AND convert_from(p.selected_hold, 'UTF8')::jsonb->>'attempt' = attempt.attempt_id::text
                AND convert_from(p.selected_hold, 'UTF8')::jsonb->>'pinOwner' = attempt.attempt_id::text
                AND convert_from(p.selected_hold, 'UTF8')::jsonb->>'snapshot' = p.snapshot_token
                AND convert_from(p.selected_hold, 'UTF8')::jsonb->>'schemaFingerprint' = p.schema_fingerprint
                AND convert_from(p.selected_hold, 'UTF8')::jsonb->>'policyFingerprint' = p.policy_fingerprint
                AND convert_from(p.acquired_hold, 'UTF8')::jsonb->>'version' = '1'
                AND convert_from(p.acquired_hold, 'UTF8')::jsonb->>'selectionSha256'
                    = encode(sha256(p.selected_hold), 'hex')
                AND convert_from(p.acquired_hold, 'UTF8')::jsonb->>'holderReference'
                    = convert_from(p.selected_hold, 'UTF8')::jsonb->>'holderReference'
                AND convert_from(p.acquired_hold, 'UTF8')::jsonb->>'sourceIdentity'
                    = convert_from(p.selected_hold, 'UTF8')::jsonb->>'sourceIdentity'))
            AND (p.connector_id, p.catalog_name, p.schema_name, p.table_name, p.snapshot_token,
                p.schema_fingerprint, p.policy_fingerprint)
                = (entry->'source'->>'connectorId', entry->'source'->>'catalog', entry->'source'->>'schema',
                    entry->'source'->>'table', entry->'snapshot'->>'snapshotToken',
                    entry->'snapshot'->>'schemaFingerprint', entry->'snapshot'->>'policyFingerprint') FOR SHARE OF p;
        IF NOT FOUND OR jsonb_array_length(attempt.source_vector->'entries') <> 1 THEN
            RAISE EXCEPTION 'plan admission requires this attempt''s exact live source hold';
        END IF;
    END IF;
    IF attempt.refresh_kind IN ('INCREMENTAL_AFFECTED_KEY','INCREMENTAL_CDC','INCREMENTAL_PARTITION_REPLACE','INCREMENTAL_APPEND_ONLY') THEN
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
    IF attempt.refresh_kind IN ('INCREMENTAL_AFFECTED_KEY','INCREMENTAL_CDC','INCREMENTAL_PARTITION_REPLACE','INCREMENTAL_APPEND_ONLY') AND NOT EXISTS (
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
