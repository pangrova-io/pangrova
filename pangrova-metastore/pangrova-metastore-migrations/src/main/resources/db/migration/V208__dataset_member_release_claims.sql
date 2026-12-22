-- The same immutable enrolled member owns acquisition and durable release.
-- A receipt-less pre-protocol release state is not reconstructed or reclaimed.
ALTER TABLE dataset_source_retention_members
    ADD COLUMN release_action VARCHAR(24),
    ADD COLUMN release_claim_id UUID UNIQUE,
    ADD COLUMN release_claimed_at TIMESTAMPTZ(6),
    ADD COLUMN release_ack_at TIMESTAMPTZ(6),
    ADD CONSTRAINT dataset_member_release_claim_shape CHECK (
        (release_action IS NULL AND release_claim_id IS NULL
            AND release_claimed_at IS NULL AND release_ack_at IS NULL)
        OR (release_action IS NOT NULL AND release_action IN ('UNPIN_CONFIRMED','REVOKE_UNCERTAIN')
            AND release_claim_id IS NOT NULL
            AND release_claimed_at IS NOT NULL
            AND ((pin_state='RELEASING' AND release_ack_at IS NULL)
                OR (pin_state='RELEASED' AND release_ack_at IS NOT NULL
                    AND release_ack_at>=release_claimed_at))));

-- Parent pin_state is a checked aggregate, never a substitute for child proof.
CREATE FUNCTION dataset_require_member_projection(p training_dataset_lifecycle)
RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE members INTEGER; absent_count INTEGER; intended_count INTEGER; pinned_count INTEGER;
        releasing_count INTEGER; released_count INTEGER; highest_ordinal INTEGER; observed JSONB; expected JSONB;
BEGIN
    SELECT count(*),count(*) FILTER (WHERE pin_state='ABSENT'),
        count(*) FILTER (WHERE pin_state='INTENDED'),count(*) FILTER (WHERE pin_state='PINNED'),
        count(*) FILTER (WHERE pin_state='RELEASING' AND release_claim_id IS NOT NULL),
        count(*) FILTER (WHERE pin_state='RELEASED' AND release_ack_at IS NOT NULL),
        max(ordinal),jsonb_object_agg(source_id,source_snapshot)
        INTO members,absent_count,intended_count,pinned_count,releasing_count,released_count,highest_ordinal,observed
        FROM dataset_source_retention_members m WHERE
        (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version)=
        (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version);
    SELECT definition_json->'source_snapshots' INTO expected FROM training_dataset_versions v WHERE
        (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)=
        (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version);
    IF members<1 OR members>16 OR highest_ordinal<>members-1 OR observed IS DISTINCT FROM expected
        OR NOT EXISTS (
        SELECT 1 FROM dataset_source_retention_members m WHERE
        (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version)=
        (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)
        AND m.ordinal=0 AND
        (m.source_id,m.source_snapshot,m.source_format,m.source_uuid,m.source_location,
         m.source_schema_fingerprint,m.source_catalog_sha256,m.pin_owner)=
        (p.source_id,p.source_snapshot,p.source_format,p.source_uuid,p.source_location,
         p.source_schema_fingerprint,p.source_catalog_sha256,p.pin_owner)) THEN
        RAISE EXCEPTION 'Dataset has no complete enrolled primary source';
    END IF;
    IF members>1 AND (p.state='PUBLISHED' OR p.job_id IS NOT NULL OR p.snapshot_source_identity IS NOT NULL) THEN
        RAISE EXCEPTION 'Dataset lifecycle requires complete member proof; multi-source reads not qualified';
    END IF;
    IF p.snapshot_source_identity IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM dataset_source_retention_members m WHERE
        (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version)=
        (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)
        AND m.ordinal=0 AND m.source_identity=p.snapshot_source_identity) THEN
        RAISE EXCEPTION 'Dataset snapshot publication differs from enrolled source identity';
    END IF;
    IF NOT (CASE p.pin_state
        WHEN 'ABSENT' THEN absent_count=members
        WHEN 'INTENDED' THEN intended_count>0 AND intended_count+pinned_count=members
        WHEN 'PINNED' THEN pinned_count=members
        WHEN 'RELEASING' THEN p.state='RETIRING' AND releasing_count>0
            AND releasing_count+released_count=members
        WHEN 'RELEASED' THEN released_count=members
        ELSE FALSE END) THEN
        RAISE EXCEPTION 'Dataset lifecycle requires complete member proof; multi-source reads not qualified';
    END IF;
END $$;

-- Replace the V177 scalar-to-member mirror. The child transition must be real.
CREATE OR REPLACE FUNCTION dataset_guard_retention_members() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    PERFORM dataset_require_member_projection(NEW);
    RETURN NEW;
END $$;

-- The aggregate's exact identity remains the enrolled member projection.
CREATE FUNCTION dataset_guard_definition_identity() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,
        NEW.source_id,NEW.source_snapshot,NEW.source_format,NEW.source_uuid,NEW.source_location,
        NEW.source_schema_fingerprint,NEW.source_catalog_sha256,NEW.pin_owner,NEW.read_strategy,
        NEW.columns_json,NEW.output_schema_bytes,NEW.output_schema_sha256,NEW.retention_until)
      IS DISTINCT FROM
       (OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version,
        OLD.source_id,OLD.source_snapshot,OLD.source_format,OLD.source_uuid,OLD.source_location,
        OLD.source_schema_fingerprint,OLD.source_catalog_sha256,OLD.pin_owner,OLD.read_strategy,
        OLD.columns_json,OLD.output_schema_bytes,OLD.output_schema_sha256,OLD.retention_until)
        OR (OLD.publication_principal IS NOT NULL AND
            (NEW.publication_principal,NEW.authorization_scope_bytes)
            IS DISTINCT FROM (OLD.publication_principal,OLD.authorization_scope_bytes)) THEN
        RAISE EXCEPTION 'Dataset retained definition and publication owner are immutable';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER dataset_definition_identity_guard BEFORE UPDATE ON training_dataset_lifecycle
    FOR EACH ROW EXECUTE FUNCTION dataset_guard_definition_identity();

CREATE FUNCTION dataset_guard_member_claim() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE p training_dataset_lifecycle%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'Dataset enrolled member evidence is immutable';
    END IF;
    SELECT * INTO p FROM training_dataset_lifecycle WHERE
        (tenant_id,catalog_name,schema_name,dataset_name,version)=
        (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version) FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Dataset source member lost its parent';
    END IF;
    IF TG_OP='INSERT' THEN
        IF p.state<>'DEFINED' OR NEW.pin_state<>'ABSENT' OR NEW.release_action IS NOT NULL THEN
            RAISE EXCEPTION 'Dataset source enrollment requires a new immutable definition';
        END IF;
        RETURN NEW;
    END IF;
    IF (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,NEW.ordinal,
        NEW.source_id,NEW.source_snapshot,NEW.source_format,NEW.source_uuid,NEW.source_location,
        NEW.source_schema_fingerprint,NEW.source_catalog_sha256,NEW.source_identity,NEW.pin_owner)
      IS DISTINCT FROM
       (OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version,OLD.ordinal,
        OLD.source_id,OLD.source_snapshot,OLD.source_format,OLD.source_uuid,OLD.source_location,
        OLD.source_schema_fingerprint,OLD.source_catalog_sha256,OLD.source_identity,OLD.pin_owner) THEN
        RAISE EXCEPTION 'Dataset enrolled member identity is immutable';
    END IF;
    IF NEW.pin_state=OLD.pin_state AND
        (NEW.release_action,NEW.release_claim_id,NEW.release_claimed_at,NEW.release_ack_at)
        IS NOT DISTINCT FROM
        (OLD.release_action,OLD.release_claim_id,OLD.release_claimed_at,OLD.release_ack_at) THEN
        RETURN NEW;
    END IF;
    IF OLD.pin_state='ABSENT' AND NEW.pin_state='INTENDED' AND p.state='DEFINED'
        AND NEW.release_action IS NULL THEN
        RETURN NEW;
    END IF;
    IF OLD.pin_state='INTENDED' AND NEW.pin_state='PINNED' AND p.state='PUBLISHING'
        AND NEW.release_action IS NULL THEN
        RETURN NEW;
    END IF;
    IF OLD.pin_state IN ('PINNED','INTENDED') AND NEW.pin_state='RELEASING'
        AND p.state='RETIRING' AND NEW.release_claimed_at>=p.retention_until
        AND NEW.release_action=(CASE OLD.pin_state WHEN 'PINNED' THEN 'UNPIN_CONFIRMED' ELSE 'REVOKE_UNCERTAIN' END)
        AND NEW.release_claim_id IS NOT NULL AND NEW.release_ack_at IS NULL
        AND NOT EXISTS (SELECT 1 FROM training_dataset_read_leases r WHERE
            (r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version)=
            (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version) AND r.state<>'DRAINED')
        AND (p.job_id IS NULL OR EXISTS (SELECT 1 FROM artifact_build_jobs j
            JOIN artifact_execution_routes route ON route.tenant_id=j.tenant_id AND route.job_id=j.job_id
            WHERE j.tenant_id=p.tenant_id AND j.job_id=p.job_id
            AND j.state IN ('PUBLISHED','FAILED','CANCELLED')
            AND NOT EXISTS (SELECT 1 FROM execution_anchor a WHERE a.execution_id=route.execution_id)
            AND (j.state<>'PUBLISHED' OR EXISTS (SELECT 1 FROM tabular_export_generations g
                WHERE g.tenant_id=p.tenant_id AND g.artifact_id=p.artifact_id AND g.generation=p.generation
                AND g.job_id=p.job_id AND g.source_id=p.source_id AND g.source_snapshot=p.source_snapshot
                AND g.state='RETIRED')))) THEN
        RETURN NEW;
    END IF;
    IF OLD.pin_state='RELEASING' AND OLD.release_claim_id IS NOT NULL AND NEW.pin_state='RELEASED'
        AND p.state='RETIRING'
        AND (NEW.release_action,NEW.release_claim_id,NEW.release_claimed_at)
            IS NOT DISTINCT FROM (OLD.release_action,OLD.release_claim_id,OLD.release_claimed_at)
        AND NEW.release_ack_at IS NOT NULL AND NEW.release_ack_at>=OLD.release_claimed_at THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'Dataset member transition lacks an exact acquisition or drained release claim';
END $$;
CREATE TRIGGER dataset_member_claim_guard BEFORE INSERT OR UPDATE OR DELETE
    ON dataset_source_retention_members FOR EACH ROW EXECUTE FUNCTION dataset_guard_member_claim();

-- Enrollment creates parent then children; child transitions precede the parent projection.
-- The final transaction must agree even if a caller forgot to update the parent.
CREATE FUNCTION dataset_verify_final_members() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE p training_dataset_lifecycle%ROWTYPE;
BEGIN
    SELECT * INTO p FROM training_dataset_lifecycle WHERE
        (tenant_id,catalog_name,schema_name,dataset_name,version)=
        (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Dataset source member lost its parent';
    END IF;
    PERFORM dataset_require_member_projection(p);
    RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER dataset_enrollment_final_guard AFTER INSERT
    ON training_dataset_lifecycle DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION dataset_verify_final_members();
CREATE CONSTRAINT TRIGGER dataset_member_projection_final_guard AFTER INSERT OR UPDATE
    ON dataset_source_retention_members DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION dataset_verify_final_members();

CREATE FUNCTION dataset_guard_member_truncate() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM dataset_source_retention_members) THEN
        RAISE EXCEPTION 'Dataset enrolled member receipts cannot be truncated';
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER dataset_member_no_truncate BEFORE TRUNCATE
    ON dataset_source_retention_members FOR EACH STATEMENT EXECUTE FUNCTION dataset_guard_member_truncate();
