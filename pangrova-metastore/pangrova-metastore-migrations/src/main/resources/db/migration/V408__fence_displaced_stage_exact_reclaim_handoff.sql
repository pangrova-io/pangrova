-- Drain old private displaced-Stage retirement roles before this upgrade; there is no historical provider
-- receipt in this witness from which a reservation can be manufactured. Preserve the original winner entirely.
ALTER TABLE stage_import_exact_joined_selections ADD COLUMN displaced_reclaim_reserved_at TIMESTAMPTZ(6);
ALTER TABLE stage_import_exact_joined_selections ADD COLUMN displaced_reclaim_bucket TEXT;
ALTER TABLE stage_import_exact_joined_selections ADD CONSTRAINT chk_displaced_stage_reclaim_handoff CHECK (
    (displaced_reclaim_reserved_at IS NULL AND displaced_reclaim_bucket IS NULL) OR
    (displaced_reclaim_reserved_at IS NOT NULL AND displaced_reclaim_bucket IS NOT NULL
     AND length(displaced_reclaim_bucket)>0 AND displaced_reclaim_bucket !~ '[/[:space:][:cntrl:]]'));
CREATE INDEX stage_exact_publication_physical_candidate
    ON stage_import_exact_publication_reservations(provider,md5(object_key));

CREATE FUNCTION guard_stage_displaced_reclaim_handoff() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.displaced_reclaim_reserved_at IS NOT NULL THEN
            RAISE EXCEPTION 'Stage joined evidence cannot be created with a retirement handoff';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'Stage exact joined evidence is immutable';
    END IF;
    IF OLD.displaced_reclaim_reserved_at IS NOT NULL THEN
        IF NEW IS DISTINCT FROM OLD THEN
            RAISE EXCEPTION 'Stage displaced retirement handoff is immutable';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.displaced_reclaim_reserved_at IS NULL OR NEW.candidate_publication_id=NEW.selected_publication_id
        OR (to_jsonb(NEW)-ARRAY['displaced_reclaim_reserved_at','displaced_reclaim_bucket'])
           IS DISTINCT FROM (to_jsonb(OLD)-ARRAY['displaced_reclaim_reserved_at','displaced_reclaim_bucket'])
        OR NOT EXISTS (SELECT 1 FROM stage_import_exact_publication_reservations r
            JOIN stage_import_copy_admissions a ON a.nonce_sha256=OLD.nonce_sha256
            WHERE r.publication_id=OLD.candidate_publication_id AND r.transfer_kind='SINGLE'
                AND r.origin_nonce_sha256=a.nonce_sha256 AND a.redeemed AND a.closed_kind='RESULT'
                AND a.closed_succeeded AND a.closed_result_sha256=OLD.closed_result_sha256
                AND a.closed_result_sha256=encode(sha256(a.closed_result_bytes),'hex')
                AND stage_exact_joined_selection_matches(OLD.nonce_sha256, OLD.candidate_publication_id,
                    OLD.selected_publication_id)
                AND NOT EXISTS (SELECT 1 FROM managed_file_exact_publication_selection winner
                    WHERE winner.publication_id=r.publication_id)) THEN
        RAISE EXCEPTION 'Stage displaced retirement requires original never-selected exact evidence';
    END IF;
    RETURN NEW;
END;
$$;
DROP TRIGGER protect_stage_exact_joined_selection ON stage_import_exact_joined_selections;
CREATE TRIGGER protect_stage_exact_joined_selection BEFORE INSERT OR UPDATE OR DELETE
    ON stage_import_exact_joined_selections FOR EACH ROW EXECUTE FUNCTION guard_stage_displaced_reclaim_handoff();
