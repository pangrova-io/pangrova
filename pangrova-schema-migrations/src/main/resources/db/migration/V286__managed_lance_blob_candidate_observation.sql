-- The independently joined SDK read is a private candidate observation,
-- not permission to update the catalog head or reclaim any original file.
-- Retain the exact receipt on the original V269/V281 stage, without
-- backfilling historical observations or introducing a parallel authority.
ALTER TABLE managed_lance_blob_stages
    ADD COLUMN candidate_observation_bytes BYTEA
        CHECK(octet_length(candidate_observation_bytes) BETWEEN 1 AND 1024),
    ADD COLUMN candidate_selection_sha256 BYTEA
        CHECK(octet_length(candidate_selection_sha256)=32),
    ADD COLUMN candidate_observer_endpoint TEXT
        CHECK(octet_length(candidate_observer_endpoint) BETWEEN 1 AND 2048),
    ADD CHECK((candidate_observation_bytes IS NULL)=(candidate_selection_sha256 IS NULL)
          AND (candidate_observation_bytes IS NULL)=(candidate_observer_endpoint IS NULL)
          AND (candidate_observation_bytes IS NULL OR retirement_bytes IS NOT NULL));

CREATE OR REPLACE FUNCTION guard_managed_lance_blob_stage() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Original managed Blob stage is retained'; END IF;
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    IF TG_OP='UPDATE' AND OLD.retirement_bytes IS NOT NULL THEN
        -- Candidate observation follows the real V281 DRAINED receipt. It
        -- adds one immutable joined read result to the same original stage.
        IF p.state<>'PREPARING' OR p.base_version<>0 OR p.inherited_membership IS NOT NULL
            OR OLD.candidate_observation_bytes IS NOT NULL OR NEW.candidate_observation_bytes IS NULL
            OR NEW.candidate_selection_sha256 IS NULL OR NEW.candidate_observer_endpoint IS NULL
            OR (to_jsonb(OLD)-ARRAY['candidate_observation_bytes','candidate_selection_sha256',
                                    'candidate_observer_endpoint'])
                IS DISTINCT FROM
               (to_jsonb(NEW)-ARRAY['candidate_observation_bytes','candidate_selection_sha256',
                                    'candidate_observer_endpoint'])
            OR NOT EXISTS (SELECT 1 FROM managed_source_prepare_invocations i
                WHERE i.invocation_id=NEW.invocation_id AND i.fingerprint=p.fingerprint
                    AND i.execution_id=p.execution_id AND i.state='DRAINED'
                    AND i.response_sha256=sha256(OLD.retirement_bytes))
            OR (SELECT count(*) FROM managed_lance_blob_stage_members m
                WHERE m.fingerprint=NEW.fingerprint AND m.state='VERIFIED')<>OLD.member_count THEN
            RAISE EXCEPTION 'Blob candidate observation requires its original verified retired stage';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.candidate_observation_bytes IS NOT NULL OR NEW.candidate_selection_sha256 IS NOT NULL
        OR NEW.candidate_observer_endpoint IS NOT NULL THEN
        RAISE EXCEPTION 'Blob candidate observation requires the original retirement first';
    END IF;
    IF p.state<>'PREPARING' OR p.base_version<>0 OR p.inherited_membership IS NOT NULL
        OR NOT EXISTS(SELECT 1 FROM managed_source_prepare_invocations i
            WHERE i.invocation_id=NEW.invocation_id AND i.fingerprint=p.fingerprint
                AND i.execution_id=p.execution_id AND i.page_index=0 AND i.after_path=''
                AND i.state='ISSUED') THEN
        RAISE EXCEPTION 'Blob stage requires its original managed CREATE issuance';
    END IF;
    IF TG_OP='INSERT' THEN
        IF NEW.inventory_bytes IS NOT NULL OR NEW.retirement_bytes IS NOT NULL OR EXISTS (
            SELECT 1 FROM managed_source_prepare_invocations i
            WHERE i.fingerprint=NEW.fingerprint AND i.invocation_id<>NEW.invocation_id)
            OR EXISTS (SELECT 1 FROM managed_source_objects o WHERE o.fingerprint=NEW.fingerprint)
            THEN RAISE EXCEPTION 'Blob stage requires the original pre-output managed CREATE'; END IF;
    ELSIF OLD.inventory_bytes IS NULL THEN
        IF NEW.inventory_bytes IS NULL OR NEW.retirement_bytes IS NOT NULL
            OR (to_jsonb(OLD)-ARRAY['inventory_bytes','member_count'])
                IS DISTINCT FROM (to_jsonb(NEW)-ARRAY['inventory_bytes','member_count']) THEN
            RAISE EXCEPTION 'Original managed Blob inventory is immutable';
        END IF;
    ELSE
        IF OLD.retirement_bytes IS NOT NULL OR NEW.retirement_bytes IS NULL
            OR (to_jsonb(OLD)-'retirement_bytes') IS DISTINCT FROM (to_jsonb(NEW)-'retirement_bytes')
            OR (SELECT count(*) FROM managed_lance_blob_stage_members m
                WHERE m.fingerprint=NEW.fingerprint AND m.state='VERIFIED')<>OLD.member_count THEN
            RAISE EXCEPTION 'Blob retirement requires every original verified member';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

-- V269 source acceptance and physical cleanup gates are deliberately unchanged.
