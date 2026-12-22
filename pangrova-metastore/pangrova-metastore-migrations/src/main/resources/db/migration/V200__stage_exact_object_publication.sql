-- Private single-object, versioned Stage publication evidence. No historical backfill or GC authority.
-- A reservation is a new physical target, an ACK is the original provider response, and verification
-- precedes immutable logical-content selection. Old content-only references keep their original interpretation.
-- This cohort is selected when the original prepared root is created, never by adopting an old
-- content-only receipt after a possible physical write. The flag is immutable and defaults to legacy.
ALTER TABLE stage_import_copy_receipts ADD COLUMN exact_publication_cohort BOOLEAN NOT NULL DEFAULT FALSE;
CREATE FUNCTION protect_stage_exact_publication_cohort() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.exact_publication_cohort IS DISTINCT FROM NEW.exact_publication_cohort THEN
        RAISE EXCEPTION 'Stage prepared publication cohort is immutable';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER protect_stage_exact_publication_cohort BEFORE UPDATE OF exact_publication_cohort
    ON stage_import_copy_receipts FOR EACH ROW EXECUTE FUNCTION protect_stage_exact_publication_cohort();

CREATE TABLE stage_import_exact_publication_reservations (
    publication_id UUID PRIMARY KEY,
    import_id UUID NOT NULL,
    source_sha256 CHAR(64) NOT NULL CHECK(source_sha256 ~ '^[a-f0-9]{64}$'),
    tenant_id TEXT NOT NULL,
    blob_tenant_scope CHAR(64) NOT NULL CHECK(blob_tenant_scope ~ '^[a-f0-9]{64}$'),
    content_sha256 CHAR(64) NOT NULL CHECK(content_sha256 ~ '^[a-f0-9]{64}$'),
    content_bytes BIGINT NOT NULL CHECK(content_bytes>=0 AND content_bytes<8388608),
    backend_sha256 CHAR(64) NOT NULL CHECK(backend_sha256 ~ '^[a-f0-9]{64}$'),
    origin_nonce_sha256 CHAR(64) NOT NULL UNIQUE REFERENCES stage_import_copy_admissions(nonce_sha256),
    provider TEXT NOT NULL CHECK(provider IN ('S3','OSS')),
    scope_sha256 CHAR(64) NOT NULL CHECK(scope_sha256=backend_sha256),
    object_key TEXT NOT NULL CHECK(octet_length(object_key) BETWEEN 1 AND 1024),
    reserved_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY(import_id,source_sha256) REFERENCES stage_import_copy_receipts(import_id,source_sha256),
    FOREIGN KEY(import_id,tenant_id) REFERENCES stage_import_manifests(import_id,tenant_id),
    UNIQUE(provider,scope_sha256,object_key)
);
CREATE INDEX stage_import_exact_publication_scope
    ON stage_import_exact_publication_reservations(import_id,source_sha256);

CREATE TABLE stage_import_exact_publication_acks (
    publication_id UUID PRIMARY KEY REFERENCES stage_import_exact_publication_reservations(publication_id),
    version_id TEXT NOT NULL CHECK(octet_length(version_id) BETWEEN 1 AND 1024 AND version_id<>'null'
        AND version_id !~ '[[:space:][:cntrl:]]'),
    acknowledged_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE stage_import_exact_publication_verifications (
    publication_id UUID PRIMARY KEY REFERENCES stage_import_exact_publication_acks(publication_id),
    content_sha256 CHAR(64) NOT NULL CHECK(content_sha256 ~ '^[a-f0-9]{64}$'),
    verified_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE managed_file_exact_publication_selection (
    tenant_id TEXT NOT NULL,
    blob_tenant_scope CHAR(64) NOT NULL CHECK(blob_tenant_scope ~ '^[a-f0-9]{64}$'),
    content_sha256 CHAR(64) NOT NULL CHECK(content_sha256 ~ '^[a-f0-9]{64}$'),
    content_bytes BIGINT NOT NULL CHECK(content_bytes>=0),
    backend_sha256 CHAR(64) NOT NULL CHECK(backend_sha256 ~ '^[a-f0-9]{64}$'),
    publication_id UUID NOT NULL UNIQUE REFERENCES stage_import_exact_publication_verifications(publication_id),
    selected_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(tenant_id,blob_tenant_scope,content_sha256,content_bytes,backend_sha256)
);

-- The existing prepared content and redeemed exact owner remain the authority; do not enroll an
-- already prepared legacy source. A predecessor's private reservation is positive cohort evidence.
CREATE FUNCTION validate_stage_exact_publication_reservation() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM stage_import_manifests WHERE import_id=NEW.import_id FOR UPDATE;
    IF NOT EXISTS(
        SELECT 1 FROM stage_import_copy_receipts r
        JOIN stage_import_copy_admissions a ON a.nonce_sha256=NEW.origin_nonce_sha256
            AND a.import_id=r.import_id AND a.source_sha256=r.source_sha256
        JOIN stage_import_manifests m ON m.import_id=r.import_id
        WHERE r.import_id=NEW.import_id AND r.source_sha256=NEW.source_sha256
          AND r.tenant_id=NEW.tenant_id AND r.blob_tenant_scope=NEW.blob_tenant_scope
          AND r.content_sha256=NEW.content_sha256 AND r.content_bytes=NEW.content_bytes
          AND r.backend_sha256=NEW.backend_sha256 AND r.exact_publication_cohort
          AND r.verified_nonce_sha256 IS NULL
          AND r.joined_nonce_sha256 IS NULL
          AND a.redeemed AND a.closed_result_sha256 IS NULL
          AND a.deadline_epoch_ms>extract(epoch FROM clock_timestamp())*1000
          AND COALESCE(a.attempt_json->>'cleanupOnly','false')='false'
          AND NOT m.aborted AND m.snapshot_version IS NULL
          AND (r.prepared_nonce_sha256=NEW.origin_nonce_sha256 OR EXISTS(
              SELECT 1 FROM stage_import_exact_publication_reservations prior
              WHERE prior.import_id=r.import_id AND prior.source_sha256=r.source_sha256))
    ) OR EXISTS(SELECT 1 FROM stage_import_write_bindings WHERE import_id=NEW.import_id)
      OR EXISTS(SELECT 1 FROM stage_import_copy_root_retirements WHERE import_id=NEW.import_id)
      OR EXISTS(SELECT 1 FROM managed_blob_multipart_transfers
            WHERE owner_kind='STAGE_IMPORT' AND owner_id=NEW.import_id::TEXT
              AND source_sha256=NEW.source_sha256) THEN
        RAISE EXCEPTION 'Stage exact publication requires its prepared content and live original owner';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER validate_stage_exact_publication_reservation BEFORE INSERT
    ON stage_import_exact_publication_reservations FOR EACH ROW
    EXECUTE FUNCTION validate_stage_exact_publication_reservation();

CREATE FUNCTION validate_stage_exact_publication_event() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE parent UUID;
DECLARE reserved stage_import_exact_publication_reservations%ROWTYPE;
BEGIN
    SELECT * INTO reserved FROM stage_import_exact_publication_reservations
        WHERE publication_id=NEW.publication_id;
    IF NOT FOUND THEN RAISE EXCEPTION 'Stage exact publication reservation is absent'; END IF;
    parent := reserved.import_id;
    PERFORM 1 FROM stage_import_manifests WHERE import_id=parent FOR UPDATE;
    IF NOT EXISTS(
        SELECT 1 FROM stage_import_copy_admissions a JOIN stage_import_manifests m
            ON m.import_id=a.import_id
        WHERE a.nonce_sha256=reserved.origin_nonce_sha256 AND a.import_id=parent
          AND a.source_sha256=reserved.source_sha256 AND a.redeemed
          AND a.closed_result_sha256 IS NULL
          AND a.deadline_epoch_ms>extract(epoch FROM clock_timestamp())*1000
          AND NOT m.aborted AND m.snapshot_version IS NULL
    ) THEN
        RAISE EXCEPTION 'Stage exact publication event lacks its live original owner';
    END IF;
    IF TG_TABLE_NAME='stage_import_exact_publication_verifications' THEN
        IF NEW.content_sha256<>reserved.content_sha256 THEN
            RAISE EXCEPTION 'Stage exact publication readback differs from prepared content';
        END IF;
    ELSIF TG_TABLE_NAME='managed_file_exact_publication_selection' THEN
        IF ROW(NEW.tenant_id,NEW.blob_tenant_scope,NEW.content_sha256,NEW.content_bytes,NEW.backend_sha256)
            IS DISTINCT FROM ROW(reserved.tenant_id,reserved.blob_tenant_scope,reserved.content_sha256,
                                 reserved.content_bytes,reserved.backend_sha256) THEN
            RAISE EXCEPTION 'Stage exact publication selection differs from original reservation';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
DO $$
DECLARE evidence_table TEXT;
BEGIN
    FOREACH evidence_table IN ARRAY ARRAY[
        'stage_import_exact_publication_acks','stage_import_exact_publication_verifications',
        'managed_file_exact_publication_selection'
    ] LOOP
        EXECUTE format('CREATE TRIGGER validate_stage_exact_publication_event BEFORE INSERT ON %I '
            || 'FOR EACH ROW EXECUTE FUNCTION validate_stage_exact_publication_event()',evidence_table);
    END LOOP;
    FOREACH evidence_table IN ARRAY ARRAY[
        'stage_import_exact_publication_reservations','stage_import_exact_publication_acks',
        'stage_import_exact_publication_verifications','managed_file_exact_publication_selection'
    ] LOOP
        EXECUTE format('CREATE TRIGGER protect_stage_exact_publication BEFORE UPDATE OR DELETE ON %I '
            || 'FOR EACH ROW EXECUTE FUNCTION reject_managed_file_evidence_mutation()',evidence_table);
        EXECUTE format('CREATE TRIGGER protect_stage_exact_publication_truncate BEFORE TRUNCATE ON %I '
            || 'FOR EACH STATEMENT EXECUTE FUNCTION reject_managed_file_evidence_mutation()',evidence_table);
    END LOOP;
END;
$$;

-- A selected physical revision is not the content-only governed URI used by existing Stage readers.
-- Keep the entire private cohort out of the legacy completion/child-write route and old retirement cohort.
CREATE FUNCTION reject_stage_exact_publication_legacy_completion() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE parent UUID;
DECLARE source_hash CHAR(64);
BEGIN
    IF TG_TABLE_NAME='managed_blob_multipart_transfers' THEN
        IF NEW.owner_kind<>'STAGE_IMPORT' THEN RETURN NEW; END IF;
        parent := NEW.owner_id::UUID;
        source_hash := NEW.source_sha256;
    ELSE
        parent := NEW.import_id;
        IF TG_TABLE_NAME='stage_import_copy_receipts' THEN
            IF NEW.verified_nonce_sha256 IS NULL AND NEW.joined_nonce_sha256 IS NULL
                AND NEW.governed_file_uri IS NULL THEN RETURN NEW; END IF;
            source_hash := NEW.source_sha256;
        END IF;
    END IF;
    PERFORM 1 FROM stage_import_manifests WHERE import_id=parent FOR UPDATE;
    IF EXISTS(SELECT 1 FROM stage_import_copy_receipts
            WHERE import_id=parent AND exact_publication_cohort
              AND (source_hash IS NULL OR source_sha256=source_hash)) THEN
        RAISE EXCEPTION 'Stage exact publication cannot enter the legacy content-only cohort';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER reject_stage_exact_publication_legacy_completion BEFORE UPDATE OF
    verified_nonce_sha256,joined_nonce_sha256,governed_file_uri ON stage_import_copy_receipts
    FOR EACH ROW EXECUTE FUNCTION reject_stage_exact_publication_legacy_completion();
CREATE TRIGGER reject_stage_exact_publication_legacy_multipart BEFORE INSERT ON managed_blob_multipart_transfers
    FOR EACH ROW EXECUTE FUNCTION reject_stage_exact_publication_legacy_completion();
CREATE TRIGGER reject_stage_exact_publication_legacy_child BEFORE INSERT ON stage_import_write_bindings
    FOR EACH ROW EXECUTE FUNCTION reject_stage_exact_publication_legacy_completion();

ALTER VIEW stage_import_unbound_copy_retirement_candidates
    RENAME TO stage_import_unbound_copy_retirement_candidates_v197;
CREATE VIEW stage_import_unbound_copy_retirement_candidates AS
SELECT candidate.* FROM stage_import_unbound_copy_retirement_candidates_v197 candidate
WHERE NOT EXISTS(SELECT 1 FROM stage_import_copy_receipts r
    WHERE r.import_id=candidate.import_id AND r.exact_publication_cohort);
