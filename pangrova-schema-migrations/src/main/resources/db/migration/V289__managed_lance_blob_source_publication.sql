-- The V281 retirement ACK remains the original invocation response. An
-- independent V286 candidate observation is a distinct retained identity;
-- never substitute it for that retirement or promote historical receipts.
ALTER TABLE managed_source_exact_closure_seals
    ADD COLUMN candidate_observation_sha256 BYTEA
        CHECK(octet_length(candidate_observation_sha256)=32);

CREATE FUNCTION require_managed_lance_blob_source_seal() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE s managed_lance_blob_stages%ROWTYPE;
BEGIN
    SELECT * INTO s FROM managed_lance_blob_stages WHERE fingerprint=NEW.fingerprint;
    IF NOT FOUND THEN
        IF NEW.candidate_observation_sha256 IS NOT NULL THEN
            RAISE EXCEPTION 'Candidate observation belongs only to the original managed Blob stage';
        END IF;
        RETURN NEW;
    END IF;
    -- V191 independently proves the DRAINED invocation, manifest size/hash
    -- and complete read seal. V289 additionally joins the actual Blob stage.
    IF s.retirement_bytes IS NULL OR s.candidate_observation_bytes IS NULL
        OR NEW.invocation_id<>s.invocation_id
        OR NEW.response_sha256 IS DISTINCT FROM sha256(s.retirement_bytes)
        OR NEW.candidate_observation_sha256 IS DISTINCT FROM sha256(s.candidate_observation_bytes)
        OR (SELECT count(*) FROM managed_lance_blob_stage_members m
            WHERE m.fingerprint=s.fingerprint AND m.state='VERIFIED')<>s.member_count
        OR (SELECT count(*) FROM managed_source_objects o WHERE o.fingerprint=s.fingerprint)<>s.member_count
        OR NEW.data_count<>s.member_count-2
        OR EXISTS (SELECT 1 FROM managed_lance_blob_stage_members m
            LEFT JOIN managed_source_objects o USING(fingerprint,relative_path)
            WHERE m.fingerprint=s.fingerprint AND (o.relative_path IS NULL
                OR o.purpose<>'SOURCE' OR o.size_bytes<>m.bytes))
        OR EXISTS (SELECT 1 FROM managed_lance_blob_stage_members m
            LEFT JOIN managed_source_exact_closure_receipts r USING(fingerprint,relative_path)
            WHERE m.fingerprint=s.fingerprint AND m.role<>'TRANSACTION'
                AND (r.relative_path IS NULL OR r.provider<>m.provider OR r.scope_sha256<>m.scope_sha256
                    OR r.object_key<>m.object_key OR r.version_id<>m.version_id
                    OR r.size_bytes<>m.bytes OR r.content_sha256<>m.sha256))
        OR EXISTS (SELECT 1 FROM managed_lance_blob_stage_members m
            LEFT JOIN managed_source_exact_closure_members r USING(fingerprint,relative_path)
            WHERE m.fingerprint=s.fingerprint AND m.role IN ('DATA','MEDIA')
                AND (r.relative_path IS NULL OR r.receipt_fingerprint<>s.fingerprint))
    THEN
        RAISE EXCEPTION 'Managed Blob source seal requires the original retired and observed exact cohort';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER managed_lance_blob_source_seal BEFORE INSERT
    ON managed_source_exact_closure_seals FOR EACH ROW EXECUTE FUNCTION require_managed_lance_blob_source_seal();

-- The original publication hold now has a positive private exit condition.
-- V191's unchanged membership/ACK guard, the normal fenced catalog CAS and the
-- write journal still apply. No public Blob writer admission or cleanup is enabled.
CREATE OR REPLACE FUNCTION hold_managed_lance_blob_stage() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state='ACCEPTED' AND OLD.state<>'ACCEPTED' AND EXISTS(
        SELECT 1 FROM managed_lance_blob_stages WHERE fingerprint=NEW.fingerprint)
        AND NOT EXISTS (
            SELECT 1 FROM managed_lance_blob_stages b
            JOIN managed_source_exact_closure_seals s USING(fingerprint)
            WHERE b.fingerprint=NEW.fingerprint AND b.retirement_bytes IS NOT NULL
                AND b.candidate_observation_bytes IS NOT NULL
                AND s.invocation_id=b.invocation_id
                AND s.response_sha256=sha256(b.retirement_bytes)
                AND s.candidate_observation_sha256=sha256(b.candidate_observation_bytes)
        ) THEN
        RAISE EXCEPTION 'Blob stage requires its complete publication and retirement protocol';
    END IF;
    RETURN NEW;
END;
$$;
