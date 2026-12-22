-- One positive exact task close, distinct from the governed FILE/child-write receipt.
-- The original Worker result is already validated by its canonical task authority.
-- Record the immutable candidate, original issuance, retained winner and exact closed result together.
CREATE TABLE stage_import_exact_joined_selections (
    nonce_sha256 CHAR(64) PRIMARY KEY REFERENCES stage_import_copy_admissions(nonce_sha256),
    candidate_publication_id UUID NOT NULL UNIQUE REFERENCES stage_import_exact_publication_verifications(publication_id),
    selected_publication_id UUID NOT NULL REFERENCES managed_file_exact_publication_selection(publication_id),
    closed_result_sha256 CHAR(64) NOT NULL CHECK(closed_result_sha256 ~ '^[a-f0-9]{64}$'),
    joined_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY(candidate_publication_id,nonce_sha256)
        REFERENCES stage_import_exact_receipt_issuances(publication_id,origin_nonce_sha256)
);

-- This historical positive relation is independent of the currently live owner, so it can be read
-- after the attempt closes or the non-published import is aborted. It does not create a reader lease.
CREATE FUNCTION stage_exact_joined_selection_matches(nonce CHAR(64),candidate UUID,selected UUID)
RETURNS BOOLEAN LANGUAGE SQL STABLE AS $$
    SELECT EXISTS(
        SELECT 1 FROM stage_import_copy_admissions a
        JOIN stage_import_manifests m ON m.import_id=a.import_id AND m.execution_id=a.execution_id
            AND m.manifest_sha256=a.manifest_sha256
        JOIN stage_import_copy_receipts p ON p.import_id=a.import_id AND p.source_sha256=a.source_sha256
            AND p.tenant_id=m.tenant_id AND p.exact_publication_cohort
        JOIN stage_import_exact_publication_reservations r ON r.publication_id=candidate
            AND r.import_id=p.import_id AND r.source_sha256=p.source_sha256 AND r.tenant_id=p.tenant_id
            AND r.blob_tenant_scope=p.blob_tenant_scope AND r.content_sha256=p.content_sha256
            AND r.content_bytes=p.content_bytes AND r.backend_sha256=p.backend_sha256
        JOIN stage_import_exact_publication_acks ra ON ra.publication_id=r.publication_id
        JOIN stage_import_exact_publication_verifications rv ON rv.publication_id=r.publication_id
            AND rv.content_sha256=r.content_sha256
        JOIN stage_import_exact_receipt_issuances i ON i.publication_id=r.publication_id
            AND i.origin_nonce_sha256=a.nonce_sha256
            AND i.admission_sha256=a.attempt_json->>'admissionSha256'
            AND i.seal_sha256=encode(sha256(i.admission_seal),'hex')
        JOIN managed_file_exact_publication_selection s ON s.publication_id=selected AND s.tenant_id=p.tenant_id
            AND s.blob_tenant_scope=p.blob_tenant_scope AND s.content_sha256=p.content_sha256
            AND s.content_bytes=p.content_bytes AND s.backend_sha256=p.backend_sha256
        JOIN stage_import_exact_publication_reservations w ON w.publication_id=s.publication_id
            AND w.tenant_id=s.tenant_id AND w.blob_tenant_scope=s.blob_tenant_scope
            AND w.content_sha256=s.content_sha256 AND w.content_bytes=s.content_bytes
            AND w.backend_sha256=s.backend_sha256
        JOIN stage_import_exact_publication_acks wa ON wa.publication_id=w.publication_id
        JOIN stage_import_exact_publication_verifications wv ON wv.publication_id=w.publication_id
            AND wv.content_sha256=w.content_sha256
        JOIN stage_import_copy_receipts wp ON wp.import_id=w.import_id AND wp.source_sha256=w.source_sha256
            AND wp.tenant_id=w.tenant_id AND wp.blob_tenant_scope=w.blob_tenant_scope
            AND wp.content_sha256=w.content_sha256 AND wp.content_bytes=w.content_bytes
            AND wp.backend_sha256=w.backend_sha256 AND wp.exact_publication_cohort
        WHERE a.nonce_sha256=nonce AND a.redeemed
          AND a.attempt_json->>'publicationMode'='EXACT_VERSIONED'
          AND COALESCE(a.attempt_json->>'cleanupOnly','false')='false'
          AND p.verified_nonce_sha256 IS NULL AND p.joined_nonce_sha256 IS NULL AND p.governed_file_uri IS NULL
          AND ((r.transfer_kind='SINGLE' AND r.origin_nonce_sha256=a.nonce_sha256)
               OR (r.transfer_kind='MULTIPART' AND stage_exact_multipart_head(r.publication_id)=a.nonce_sha256))
          AND NOT EXISTS(SELECT 1 FROM stage_import_copy_root_retirements t
                         WHERE t.import_id IN (r.import_id,w.import_id))
    )
$$;

CREATE FUNCTION validate_stage_exact_joined_selection() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE reserved stage_import_exact_publication_reservations%ROWTYPE;
BEGIN
    SELECT * INTO reserved FROM stage_import_exact_publication_reservations
        WHERE publication_id=NEW.candidate_publication_id;
    IF NOT FOUND THEN RAISE EXCEPTION 'Stage exact joined candidate is absent'; END IF;
    PERFORM 1 FROM stage_import_manifests WHERE import_id=reserved.import_id FOR UPDATE;
    IF NOT stage_exact_multipart_live_nonce(reserved,NEW.nonce_sha256)
        OR NOT stage_exact_joined_selection_matches(NEW.nonce_sha256,NEW.candidate_publication_id,
             NEW.selected_publication_id) THEN
        RAISE EXCEPTION 'Stage exact joined selection requires its live original and retained proofs';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER validate_stage_exact_joined_selection BEFORE INSERT ON stage_import_exact_joined_selections
    FOR EACH ROW EXECUTE FUNCTION validate_stage_exact_joined_selection();

-- A witness and the original RESULT close must commit atomically, in either normal transaction ordering.
CREATE FUNCTION require_stage_exact_joined_result() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS(SELECT 1 FROM stage_import_copy_admissions a WHERE a.nonce_sha256=NEW.nonce_sha256
                    AND a.closed_kind='RESULT' AND a.closed_succeeded AND a.redeemed
                    AND a.closed_result_sha256=NEW.closed_result_sha256
                    AND a.closed_result_sha256=encode(sha256(a.closed_result_bytes),'hex')) THEN
        RAISE EXCEPTION 'Stage exact joined selection lacks its exact closed original result';
    END IF;
    RETURN NEW;
END;
$$;
CREATE CONSTRAINT TRIGGER require_stage_exact_joined_result AFTER INSERT ON stage_import_exact_joined_selections
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION require_stage_exact_joined_result();

CREATE FUNCTION protect_stage_exact_result_close() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.closed_succeeded AND NEW.attempt_json->>'publicationMode'='EXACT_VERSIONED'
        AND NOT EXISTS(SELECT 1 FROM stage_import_exact_joined_selections j
            WHERE j.nonce_sha256=NEW.nonce_sha256 AND j.closed_result_sha256=NEW.closed_result_sha256
              AND stage_exact_joined_selection_matches(j.nonce_sha256,j.candidate_publication_id,
                  j.selected_publication_id)) THEN
        RAISE EXCEPTION 'Stage exact success requires its original joined selection witness';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER protect_stage_exact_result_close BEFORE INSERT OR UPDATE OF closed_result_sha256,closed_succeeded
    ON stage_import_copy_admissions FOR EACH ROW EXECUTE FUNCTION protect_stage_exact_result_close();

CREATE TRIGGER protect_stage_exact_joined_selection BEFORE UPDATE OR DELETE ON stage_import_exact_joined_selections
    FOR EACH ROW EXECUTE FUNCTION reject_managed_file_evidence_mutation();
CREATE TRIGGER protect_stage_exact_joined_selection_truncate BEFORE TRUNCATE ON stage_import_exact_joined_selections
    FOR EACH STATEMENT EXECUTE FUNCTION reject_managed_file_evidence_mutation();
