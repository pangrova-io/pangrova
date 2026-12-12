-- Preserve all V269 stage/member receipts. A successful local RETIRE is
-- additional evidence, never inferred from absence or a finished prepare RPC.
ALTER TABLE managed_lance_blob_stages ADD COLUMN retirement_bytes BYTEA
    CHECK(octet_length(retirement_bytes) BETWEEN 1 AND 1024);

CREATE OR REPLACE FUNCTION guard_managed_lance_blob_stage() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Original managed Blob stage is retained'; END IF;
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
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

-- A complete verified original member set plus the actual retained RETIRE
-- response can drain this precise invocation. No legacy joined RPC substitutes.
CREATE OR REPLACE FUNCTION hold_managed_lance_blob_invocation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.state='ISSUED' AND NEW.state='DRAINED' AND EXISTS (
        SELECT 1 FROM managed_lance_blob_stages s WHERE s.invocation_id=NEW.invocation_id
            AND (s.retirement_bytes IS NULL OR NEW.response_sha256 IS DISTINCT FROM sha256(s.retirement_bytes))) THEN
        RAISE EXCEPTION 'Blob stage requires its original SDK retirement proof';
    END IF;
    RETURN NEW;
END;
$$;
-- V269 acceptance guard intentionally remains in place. Original physical
-- outputs are retained; cleanup is still disallowed by the catalog host.
