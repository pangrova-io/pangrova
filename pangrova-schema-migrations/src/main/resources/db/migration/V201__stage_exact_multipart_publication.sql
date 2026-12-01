-- Private versioned multipart extends the V200 exact cohort, never the legacy content-only route.
-- Every existing reservation remains SINGLE. Only new large reservations carry a deterministic plan.
ALTER TABLE stage_import_exact_publication_reservations
    ADD COLUMN transfer_kind TEXT NOT NULL DEFAULT 'SINGLE',
    ADD COLUMN multipart_part_bytes BIGINT,
    ADD COLUMN multipart_part_count INTEGER;
ALTER TABLE stage_import_exact_publication_reservations
    DROP CONSTRAINT stage_import_exact_publication_reservations_content_bytes_check,
    ADD CONSTRAINT stage_exact_publication_transfer_plan CHECK (
        (transfer_kind='SINGLE' AND content_bytes>=0 AND content_bytes<8388608
            AND multipart_part_bytes IS NULL AND multipart_part_count IS NULL)
        OR (transfer_kind='MULTIPART' AND content_bytes BETWEEN 8388608 AND 5497558138880
            AND multipart_part_bytes IS NOT NULL AND multipart_part_count IS NOT NULL
            AND multipart_part_bytes=GREATEST(8388608,(content_bytes+9999)/10000)
            AND multipart_part_count=(content_bytes+multipart_part_bytes-1)/multipart_part_bytes
            AND multipart_part_count BETWEEN 1 AND 10000));

-- Linear ownership custody, attached to the existing redeemed Stage nonce. No mutable owner pointer.
CREATE TABLE stage_import_exact_multipart_custody (
    publication_id UUID NOT NULL REFERENCES stage_import_exact_publication_reservations(publication_id),
    custodian_nonce_sha256 CHAR(64) NOT NULL UNIQUE REFERENCES stage_import_copy_admissions(nonce_sha256),
    predecessor_nonce_sha256 CHAR(64),
    admitted_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(publication_id,custodian_nonce_sha256),
    FOREIGN KEY(publication_id,predecessor_nonce_sha256)
        REFERENCES stage_import_exact_multipart_custody(publication_id,custodian_nonce_sha256),
    CHECK(predecessor_nonce_sha256 IS DISTINCT FROM custodian_nonce_sha256),
    UNIQUE(publication_id,predecessor_nonce_sha256)
);
CREATE UNIQUE INDEX stage_exact_multipart_initial_custody ON stage_import_exact_multipart_custody(publication_id)
    WHERE predecessor_nonce_sha256 IS NULL;

-- The fresh reservation/first custody is the initiation intent. No part before the original upload ACK.
CREATE TABLE stage_import_exact_multipart_uploads (
    publication_id UUID PRIMARY KEY REFERENCES stage_import_exact_publication_reservations(publication_id),
    custodian_nonce_sha256 CHAR(64) NOT NULL,
    upload_id TEXT NOT NULL CHECK(octet_length(upload_id) BETWEEN 1 AND 4096
        AND upload_id !~ '[[:cntrl:]]' AND length(btrim(upload_id))>0),
    acknowledged_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY(publication_id,custodian_nonce_sha256)
        REFERENCES stage_import_exact_multipart_custody(publication_id,custodian_nonce_sha256)
);

CREATE TABLE stage_import_exact_multipart_part_intents (
    publication_id UUID NOT NULL REFERENCES stage_import_exact_multipart_uploads(publication_id),
    part_number INTEGER NOT NULL CHECK(part_number BETWEEN 1 AND 10000),
    custodian_nonce_sha256 CHAR(64) NOT NULL,
    offset_bytes BIGINT NOT NULL CHECK(offset_bytes>=0),
    size_bytes BIGINT NOT NULL CHECK(size_bytes>0),
    issued_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(publication_id,part_number),
    UNIQUE(publication_id,part_number,custodian_nonce_sha256),
    FOREIGN KEY(publication_id,custodian_nonce_sha256)
        REFERENCES stage_import_exact_multipart_custody(publication_id,custodian_nonce_sha256)
);
CREATE TABLE stage_import_exact_multipart_part_acks (
    publication_id UUID NOT NULL,
    part_number INTEGER NOT NULL,
    custodian_nonce_sha256 CHAR(64) NOT NULL,
    etag TEXT NOT NULL CHECK(octet_length(etag) BETWEEN 1 AND 1024
        AND etag !~ '[[:cntrl:]]' AND length(btrim(etag))>0),
    acknowledged_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(publication_id,part_number),
    FOREIGN KEY(publication_id,part_number,custodian_nonce_sha256)
        REFERENCES stage_import_exact_multipart_part_intents(publication_id,part_number,custodian_nonce_sha256)
);

-- The complete intent freezes the whole immutable contiguous acknowledged manifest before provider I/O.
CREATE TABLE stage_import_exact_multipart_complete_intents (
    publication_id UUID PRIMARY KEY REFERENCES stage_import_exact_multipart_uploads(publication_id),
    custodian_nonce_sha256 CHAR(64) NOT NULL,
    issued_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY(publication_id,custodian_nonce_sha256)
        REFERENCES stage_import_exact_multipart_custody(publication_id,custodian_nonce_sha256)
);

CREATE FUNCTION stage_exact_multipart_head(publication UUID) RETURNS CHAR(64) LANGUAGE SQL AS $$
    SELECT c.custodian_nonce_sha256 FROM stage_import_exact_multipart_custody c
    WHERE c.publication_id=publication AND NOT EXISTS(
        SELECT 1 FROM stage_import_exact_multipart_custody later
        WHERE later.publication_id=c.publication_id AND later.predecessor_nonce_sha256=c.custodian_nonce_sha256)
$$;

CREATE FUNCTION stage_exact_multipart_live_nonce(
    reserved stage_import_exact_publication_reservations, nonce CHAR(64))
RETURNS BOOLEAN LANGUAGE SQL AS $$
    SELECT EXISTS(
        SELECT 1 FROM stage_import_copy_admissions a JOIN stage_import_manifests m ON m.import_id=a.import_id
        WHERE a.nonce_sha256=nonce AND a.import_id=reserved.import_id
          AND a.source_sha256=reserved.source_sha256 AND a.redeemed
          AND a.closed_result_sha256 IS NULL
          AND a.deadline_epoch_ms>extract(epoch FROM clock_timestamp())*1000
          AND COALESCE(a.attempt_json->>'cleanupOnly','false')='false'
          AND NOT m.aborted AND m.snapshot_version IS NULL
    ) AND NOT EXISTS(SELECT 1 FROM stage_import_write_bindings WHERE import_id=reserved.import_id)
      AND NOT EXISTS(SELECT 1 FROM stage_import_copy_root_retirements WHERE import_id=reserved.import_id)
$$;

CREATE FUNCTION stage_exact_multipart_pending_part(publication UUID) RETURNS BOOLEAN LANGUAGE SQL AS $$
    SELECT EXISTS(SELECT 1 FROM stage_import_exact_multipart_part_intents i
        WHERE i.publication_id=publication AND NOT EXISTS(
            SELECT 1 FROM stage_import_exact_multipart_part_acks a
            WHERE a.publication_id=i.publication_id AND a.part_number=i.part_number))
$$;

CREATE FUNCTION validate_stage_exact_multipart_custody() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE reserved stage_import_exact_publication_reservations%ROWTYPE;
BEGIN
    SELECT * INTO reserved FROM stage_import_exact_publication_reservations WHERE publication_id=NEW.publication_id;
    IF NOT FOUND OR reserved.transfer_kind<>'MULTIPART' THEN
        RAISE EXCEPTION 'Stage exact multipart custody requires its planned reservation';
    END IF;
    PERFORM 1 FROM stage_import_manifests WHERE import_id=reserved.import_id FOR UPDATE;
    IF NOT stage_exact_multipart_live_nonce(reserved,NEW.custodian_nonce_sha256) THEN
        RAISE EXCEPTION 'Stage exact multipart custody requires its live Stage nonce';
    END IF;
    IF NEW.predecessor_nonce_sha256 IS NULL THEN
        IF reserved.origin_nonce_sha256<>NEW.custodian_nonce_sha256 OR
            stage_exact_multipart_head(NEW.publication_id) IS NOT NULL THEN
            RAISE EXCEPTION 'Stage exact multipart initiation cannot be repeated';
        END IF;
    ELSE
        IF stage_exact_multipart_head(NEW.publication_id) IS DISTINCT FROM NEW.predecessor_nonce_sha256
            OR NOT EXISTS(SELECT 1 FROM stage_import_copy_admissions a
                WHERE a.nonce_sha256=NEW.predecessor_nonce_sha256 AND a.import_id=reserved.import_id
                  AND a.source_sha256=reserved.source_sha256 AND a.closed_kind='PREDECESSOR_SEAL'
                  AND a.closed_succeeded=FALSE)
            OR NOT EXISTS(SELECT 1 FROM stage_import_exact_multipart_uploads u
                WHERE u.publication_id=NEW.publication_id)
            OR stage_exact_multipart_pending_part(NEW.publication_id)
            OR (EXISTS(SELECT 1 FROM stage_import_exact_multipart_complete_intents c
                       WHERE c.publication_id=NEW.publication_id)
                AND NOT EXISTS(SELECT 1 FROM stage_import_exact_publication_acks a
                               WHERE a.publication_id=NEW.publication_id)) THEN
            RAISE EXCEPTION 'Stage exact multipart predecessor is not proved drained with settled original receipts';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER validate_stage_exact_multipart_custody BEFORE INSERT ON stage_import_exact_multipart_custody
    FOR EACH ROW EXECUTE FUNCTION validate_stage_exact_multipart_custody();

CREATE FUNCTION validate_stage_exact_multipart_event() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE reserved stage_import_exact_publication_reservations%ROWTYPE;
BEGIN
    SELECT * INTO reserved FROM stage_import_exact_publication_reservations WHERE publication_id=NEW.publication_id;
    IF NOT FOUND OR reserved.transfer_kind<>'MULTIPART' THEN
        RAISE EXCEPTION 'Stage exact multipart event requires its planned reservation';
    END IF;
    PERFORM 1 FROM stage_import_manifests WHERE import_id=reserved.import_id FOR UPDATE;
    IF stage_exact_multipart_head(NEW.publication_id) IS DISTINCT FROM NEW.custodian_nonce_sha256
        OR NOT stage_exact_multipart_live_nonce(reserved,NEW.custodian_nonce_sha256) THEN
        RAISE EXCEPTION 'Stage exact multipart event requires its current live custodian';
    END IF;
    IF TG_TABLE_NAME='stage_import_exact_multipart_uploads' THEN
        IF NEW.custodian_nonce_sha256<>reserved.origin_nonce_sha256 THEN
            RAISE EXCEPTION 'Stage exact multipart upload ACK must be its original custodian';
        END IF;
    ELSIF TG_TABLE_NAME='stage_import_exact_multipart_part_intents' THEN
        IF EXISTS(SELECT 1 FROM stage_import_exact_multipart_complete_intents c
                  WHERE c.publication_id=NEW.publication_id)
            OR stage_exact_multipart_pending_part(NEW.publication_id)
            OR NEW.part_number>reserved.multipart_part_count
            OR NEW.part_number<>(SELECT count(*)+1 FROM stage_import_exact_multipart_part_intents i
                                 WHERE i.publication_id=NEW.publication_id)
            OR NEW.offset_bytes<>(NEW.part_number-1)*reserved.multipart_part_bytes
            OR NEW.size_bytes<>LEAST(reserved.multipart_part_bytes,reserved.content_bytes-NEW.offset_bytes) THEN
            RAISE EXCEPTION 'Stage exact multipart part is not the next untouched planned byte window';
        END IF;
    ELSIF TG_TABLE_NAME='stage_import_exact_multipart_complete_intents' THEN
        IF stage_exact_multipart_pending_part(NEW.publication_id)
            OR (SELECT count(*) FROM stage_import_exact_multipart_part_acks a
                WHERE a.publication_id=NEW.publication_id)<>reserved.multipart_part_count THEN
            RAISE EXCEPTION 'Stage exact multipart completion lacks its original complete part manifest';
        END IF;
    END IF;
    -- A part ACK also has a composite FK to the exact issue and its original custodian.
    RETURN NEW;
END;
$$;
DO $$
DECLARE evidence_table TEXT;
BEGIN
    FOREACH evidence_table IN ARRAY ARRAY[
        'stage_import_exact_multipart_uploads','stage_import_exact_multipart_part_intents',
        'stage_import_exact_multipart_part_acks','stage_import_exact_multipart_complete_intents'
    ] LOOP
        EXECUTE format('CREATE TRIGGER validate_stage_exact_multipart_event BEFORE INSERT ON %I '
            || 'FOR EACH ROW EXECUTE FUNCTION validate_stage_exact_multipart_event()',evidence_table);
    END LOOP;
    FOREACH evidence_table IN ARRAY ARRAY[
        'stage_import_exact_multipart_custody','stage_import_exact_multipart_uploads',
        'stage_import_exact_multipart_part_intents','stage_import_exact_multipart_part_acks',
        'stage_import_exact_multipart_complete_intents'
    ] LOOP
        EXECUTE format('CREATE TRIGGER protect_stage_exact_multipart BEFORE UPDATE OR DELETE ON %I '
            || 'FOR EACH ROW EXECUTE FUNCTION reject_managed_file_evidence_mutation()',evidence_table);
        EXECUTE format('CREATE TRIGGER protect_stage_exact_multipart_truncate BEFORE TRUNCATE ON %I '
            || 'FOR EACH STATEMENT EXECUTE FUNCTION reject_managed_file_evidence_mutation()',evidence_table);
    END LOOP;
END;
$$;

-- Preserve the existing SINGLE branch exactly, with a distinct custody branch for MULTIPART.
-- Only the original complete-intent custodian can first record the original ACK.
CREATE OR REPLACE FUNCTION validate_stage_exact_publication_event() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE parent UUID;
DECLARE reserved stage_import_exact_publication_reservations%ROWTYPE;
DECLARE custodian CHAR(64);
BEGIN
    SELECT * INTO reserved FROM stage_import_exact_publication_reservations
        WHERE publication_id=NEW.publication_id;
    IF NOT FOUND THEN RAISE EXCEPTION 'Stage exact publication reservation is absent'; END IF;
    parent := reserved.import_id;
    PERFORM 1 FROM stage_import_manifests WHERE import_id=parent FOR UPDATE;
    IF reserved.transfer_kind='MULTIPART' THEN
        custodian := stage_exact_multipart_head(NEW.publication_id);
        IF custodian IS NULL OR NOT stage_exact_multipart_live_nonce(reserved,custodian)
            OR (TG_TABLE_NAME='stage_import_exact_publication_acks' AND NOT EXISTS(
                SELECT 1 FROM stage_import_exact_multipart_complete_intents c
                WHERE c.publication_id=NEW.publication_id AND c.custodian_nonce_sha256=custodian)) THEN
            RAISE EXCEPTION 'Stage exact multipart ACK or verification lacks its live custody and completion intent';
        END IF;
    ELSIF NOT EXISTS(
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
