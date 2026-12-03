-- Evidence-only extension. Existing V200/V201 reservations remain unenrolled, without historical backfill.
ALTER TABLE stage_import_exact_publication_reservations
    ADD COLUMN late_receipt_cohort BOOLEAN NOT NULL DEFAULT FALSE;

-- Capture the exact canonical task issuance before the originating physical operation can be submitted.
-- This is immutable evidence, not a second scheduler or a foreign key that blocks journal purging.
CREATE TABLE stage_import_exact_receipt_issuances (
    publication_id UUID NOT NULL REFERENCES stage_import_exact_publication_reservations(publication_id),
    origin_nonce_sha256 CHAR(64) NOT NULL REFERENCES stage_import_copy_admissions(nonce_sha256),
    issued_event_id UUID NOT NULL UNIQUE,
    admission_sha256 CHAR(64) NOT NULL CHECK(admission_sha256 ~ '^[a-f0-9]{64}$'),
    admission_seal BYTEA NOT NULL CHECK(octet_length(admission_seal) BETWEEN 1 AND 65536),
    seal_sha256 CHAR(64) NOT NULL CHECK(seal_sha256=encode(sha256(admission_seal),'hex')),
    captured_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(publication_id,origin_nonce_sha256)
);

CREATE FUNCTION validate_stage_exact_receipt_issuance() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE reserved stage_import_exact_publication_reservations%ROWTYPE;
BEGIN
    SELECT * INTO reserved FROM stage_import_exact_publication_reservations WHERE publication_id=NEW.publication_id;
    IF NOT FOUND OR NOT reserved.late_receipt_cohort THEN
        RAISE EXCEPTION 'Stage original receipt issuance requires its pre-enrolled reservation';
    END IF;
    PERFORM 1 FROM stage_import_manifests WHERE import_id=reserved.import_id FOR UPDATE;
    IF NOT stage_exact_multipart_live_nonce(reserved,NEW.origin_nonce_sha256)
        OR (reserved.transfer_kind='SINGLE' AND reserved.origin_nonce_sha256<>NEW.origin_nonce_sha256)
        OR (reserved.transfer_kind='MULTIPART' AND
            stage_exact_multipart_head(NEW.publication_id) IS DISTINCT FROM NEW.origin_nonce_sha256)
        OR NOT EXISTS(
            SELECT 1 FROM stage_import_copy_admissions a JOIN task_state_journal j
              ON j.event_id=NEW.issued_event_id AND j.query_id=a.execution_id AND j.task_id=a.task_id
              AND j.worker_id=a.attempt_json->>'workerId'
              AND j.coordinator_id=a.owner_id AND j.owner_incarnation=a.owner_incarnation
              AND j.owner_fencing_token=a.owner_fencing_token AND j.state='SCHEDULED'
            WHERE a.nonce_sha256=NEW.origin_nonce_sha256
              AND a.import_id=reserved.import_id AND a.source_sha256=reserved.source_sha256
              AND a.attempt_json->>'admissionSha256'=NEW.admission_sha256 AND j.admission_seal=NEW.admission_seal)
    THEN
        RAISE EXCEPTION 'Stage original receipt issuance lacks its actual live canonical scheduled origin';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER validate_stage_exact_receipt_issuance BEFORE INSERT ON stage_import_exact_receipt_issuances
    FOR EACH ROW EXECUTE FUNCTION validate_stage_exact_receipt_issuance();

-- Enrollment and original issuance must commit together. A later transaction cannot fill an old missing proof.
CREATE FUNCTION require_stage_exact_receipt_issuance() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE nonce CHAR(64);
BEGIN
    IF TG_TABLE_NAME='stage_import_exact_publication_reservations' THEN
        IF NOT NEW.late_receipt_cohort THEN RETURN NEW; END IF;
        nonce := NEW.origin_nonce_sha256;
    ELSE
        IF NOT EXISTS(SELECT 1 FROM stage_import_exact_publication_reservations r
                      WHERE r.publication_id=NEW.publication_id AND r.late_receipt_cohort) THEN RETURN NEW; END IF;
        nonce := NEW.custodian_nonce_sha256;
    END IF;
    IF NOT EXISTS(SELECT 1 FROM stage_import_exact_receipt_issuances i
                  WHERE i.publication_id=NEW.publication_id AND i.origin_nonce_sha256=nonce) THEN
        RAISE EXCEPTION 'Stage pre-enrolled receipt issuance must commit with original reservation/custody';
    END IF;
    RETURN NEW;
END;
$$;
CREATE CONSTRAINT TRIGGER require_stage_exact_receipt_reservation AFTER INSERT
    ON stage_import_exact_publication_reservations DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION require_stage_exact_receipt_issuance();
CREATE CONSTRAINT TRIGGER require_stage_exact_receipt_custody AFTER INSERT
    ON stage_import_exact_multipart_custody DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION require_stage_exact_receipt_issuance();

-- This ledger deliberately has no consumer in the active ACK, verification, selection, custody or cleanup views.
-- Each row records only the definitive original joined provider response for an already issued physical operation.
CREATE TABLE stage_import_exact_late_observations (
    publication_id UUID NOT NULL,
    origin_nonce_sha256 CHAR(64) NOT NULL,
    operation_kind TEXT NOT NULL CHECK(operation_kind IN ('SINGLE_PUT','MULTIPART_INIT','PART','COMPLETE')),
    part_number INTEGER NOT NULL CHECK(part_number BETWEEN 0 AND 10000),
    part_offset_bytes BIGINT CHECK(part_offset_bytes>=0),
    part_size_bytes BIGINT CHECK(part_size_bytes>0),
    upload_id TEXT CHECK(octet_length(upload_id) BETWEEN 1 AND 4096
        AND upload_id !~ '[[:cntrl:]]' AND length(btrim(upload_id))>0),
    part_etag TEXT CHECK(octet_length(part_etag) BETWEEN 1 AND 1024
        AND part_etag !~ '[[:cntrl:]]' AND length(btrim(part_etag))>0),
    version_id TEXT CHECK(octet_length(version_id) BETWEEN 1 AND 1024 AND version_id<>'null'
        AND version_id !~ '[[:space:][:cntrl:]]'),
    observed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(publication_id,operation_kind,part_number),
    FOREIGN KEY(publication_id,origin_nonce_sha256)
        REFERENCES stage_import_exact_receipt_issuances(publication_id,origin_nonce_sha256),
    CHECK(
        (operation_kind='SINGLE_PUT' AND part_number=0 AND part_offset_bytes IS NULL
            AND part_size_bytes IS NULL AND upload_id IS NULL AND part_etag IS NULL AND version_id IS NOT NULL)
        OR (operation_kind='MULTIPART_INIT' AND part_number=0 AND part_offset_bytes IS NULL
            AND part_size_bytes IS NULL AND upload_id IS NOT NULL AND part_etag IS NULL AND version_id IS NULL)
        OR (operation_kind='PART' AND part_number>0 AND part_offset_bytes IS NOT NULL
            AND part_size_bytes IS NOT NULL AND upload_id IS NOT NULL AND part_etag IS NOT NULL AND version_id IS NULL)
        OR (operation_kind='COMPLETE' AND part_number=0 AND part_offset_bytes IS NULL
            AND part_size_bytes IS NULL AND upload_id IS NOT NULL AND part_etag IS NULL AND version_id IS NOT NULL))
);

CREATE FUNCTION validate_stage_exact_late_observation() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE reserved stage_import_exact_publication_reservations%ROWTYPE;
BEGIN
    SELECT * INTO reserved FROM stage_import_exact_publication_reservations WHERE publication_id=NEW.publication_id;
    IF NOT FOUND OR NOT reserved.late_receipt_cohort THEN
        RAISE EXCEPTION 'Late Stage original observation lacks its pre-enrolled reservation';
    END IF;
    PERFORM 1 FROM stage_import_manifests WHERE import_id=reserved.import_id FOR UPDATE;
    -- The old nonce is retained as evidence; this predicate grants no current execution or user permission.
    IF NOT EXISTS(
        SELECT 1 FROM stage_import_copy_admissions a
        JOIN stage_import_exact_receipt_issuances i ON i.publication_id=NEW.publication_id
            AND i.origin_nonce_sha256=a.nonce_sha256
        WHERE a.nonce_sha256=NEW.origin_nonce_sha256 AND a.import_id=reserved.import_id
            AND a.source_sha256=reserved.source_sha256 AND a.redeemed
            AND (a.closed_result_sha256 IS NOT NULL
                OR a.deadline_epoch_ms<=extract(epoch FROM clock_timestamp())*1000
                OR NOT EXISTS(SELECT 1 FROM execution_anchor e WHERE e.execution_id=a.execution_id
                    AND e.owner_id=a.owner_id AND e.owner_incarnation=a.owner_incarnation
                    AND e.fencing_token=a.owner_fencing_token AND e.expires_at>clock_timestamp()))
    ) THEN
        RAISE EXCEPTION 'Late Stage original observation requires its definitively non-current originating admission';
    END IF;
    IF NEW.operation_kind='SINGLE_PUT' THEN
        IF reserved.transfer_kind<>'SINGLE' OR reserved.origin_nonce_sha256<>NEW.origin_nonce_sha256
            OR EXISTS(SELECT 1 FROM stage_import_exact_publication_acks a
                      WHERE a.publication_id=NEW.publication_id) THEN
            RAISE EXCEPTION 'Late Stage single observation differs from unresolved original PUT';
        END IF;
    ELSIF NEW.operation_kind='MULTIPART_INIT' THEN
        IF reserved.transfer_kind<>'MULTIPART' OR reserved.origin_nonce_sha256<>NEW.origin_nonce_sha256
            OR NOT EXISTS(SELECT 1 FROM stage_import_exact_multipart_custody c
                          WHERE c.publication_id=NEW.publication_id
                            AND c.custodian_nonce_sha256=NEW.origin_nonce_sha256 AND c.predecessor_nonce_sha256 IS NULL)
            OR EXISTS(SELECT 1 FROM stage_import_exact_multipart_uploads u
                      WHERE u.publication_id=NEW.publication_id) THEN
            RAISE EXCEPTION 'Late Stage initialization observation differs from unresolved original issue';
        END IF;
    ELSIF NEW.operation_kind='PART' THEN
        IF reserved.transfer_kind<>'MULTIPART' OR NOT EXISTS(
            SELECT 1 FROM stage_import_exact_multipart_part_intents p
            JOIN stage_import_exact_multipart_uploads u USING(publication_id)
            WHERE p.publication_id=NEW.publication_id AND p.part_number=NEW.part_number
                AND p.custodian_nonce_sha256=NEW.origin_nonce_sha256
                AND p.offset_bytes=NEW.part_offset_bytes AND p.size_bytes=NEW.part_size_bytes
                AND u.upload_id=NEW.upload_id)
            OR EXISTS(SELECT 1 FROM stage_import_exact_multipart_part_acks a
                      WHERE a.publication_id=NEW.publication_id AND a.part_number=NEW.part_number) THEN
            RAISE EXCEPTION 'Late Stage part observation differs from unresolved original part issue';
        END IF;
    ELSE
        IF reserved.transfer_kind<>'MULTIPART' OR NOT EXISTS(
            SELECT 1 FROM stage_import_exact_multipart_complete_intents c
            JOIN stage_import_exact_multipart_uploads u USING(publication_id)
            WHERE c.publication_id=NEW.publication_id AND c.custodian_nonce_sha256=NEW.origin_nonce_sha256
                AND u.upload_id=NEW.upload_id)
            OR EXISTS(SELECT 1 FROM stage_import_exact_publication_acks a
                      WHERE a.publication_id=NEW.publication_id) THEN
            RAISE EXCEPTION 'Late Stage completion observation differs from unresolved original complete issue';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER validate_stage_exact_late_observation BEFORE INSERT ON stage_import_exact_late_observations
    FOR EACH ROW EXECUTE FUNCTION validate_stage_exact_late_observation();

DO $$
DECLARE evidence_table TEXT;
BEGIN
    FOREACH evidence_table IN ARRAY ARRAY[
        'stage_import_exact_receipt_issuances','stage_import_exact_late_observations'
    ] LOOP
        EXECUTE format('CREATE TRIGGER protect_stage_original_receipt BEFORE UPDATE OR DELETE ON %I '
            || 'FOR EACH ROW EXECUTE FUNCTION reject_managed_file_evidence_mutation()',evidence_table);
        EXECUTE format('CREATE TRIGGER protect_stage_original_receipt_truncate BEFORE TRUNCATE ON %I '
            || 'FOR EACH STATEMENT EXECUTE FUNCTION reject_managed_file_evidence_mutation()',evidence_table);
    END LOOP;
END;
$$;
