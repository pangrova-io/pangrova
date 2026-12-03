-- An installed Stage host advertises its actual immutable source bounds.
-- Existing registrations with unknown policy remain held, not backfilled.
ALTER TABLE worker_registry
    ADD COLUMN stage_preparation_max_source_bytes BIGINT,
    ADD COLUMN stage_preparation_allowed_mime_types JSONB,
    ADD CONSTRAINT worker_registry_stage_preparation_source_policy_check CHECK (
        (stage_preparation_max_source_bytes IS NULL AND stage_preparation_allowed_mime_types IS NULL)
        OR (stage_preparation_max_source_bytes IS NOT NULL AND stage_preparation_max_source_bytes > 0
            AND stage_preparation_allowed_mime_types IS NOT NULL
            AND stage_preparation_mode IS NOT NULL AND stage_preparation_backend_sha256 IS NOT NULL
            AND jsonb_typeof(stage_preparation_allowed_mime_types)='array'
            AND jsonb_array_length(stage_preparation_allowed_mime_types) BETWEEN 1 AND 128)
    );

CREATE OR REPLACE FUNCTION require_immutable_worker_stage_preparation() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
DECLARE
    canonical_mime_types JSONB;
BEGIN
    IF TG_OP='UPDATE' THEN
        IF OLD.admission_domain_id IS NOT DISTINCT FROM NEW.admission_domain_id
            AND OLD.incarnation_id IS NOT DISTINCT FROM NEW.incarnation_id THEN
            IF OLD.stage_preparation_mode IS DISTINCT FROM NEW.stage_preparation_mode
                OR OLD.stage_preparation_backend_sha256 IS DISTINCT FROM NEW.stage_preparation_backend_sha256
                OR OLD.stage_preparation_max_source_bytes IS DISTINCT FROM NEW.stage_preparation_max_source_bytes
                OR OLD.stage_preparation_allowed_mime_types IS DISTINCT FROM NEW.stage_preparation_allowed_mime_types THEN
                RAISE EXCEPTION 'Worker Stage preparation capability is immutable within one incarnation'
                    USING ERRCODE = '23514';
            END IF;
            RETURN NEW;
        END IF;
    END IF;
    IF NEW.stage_preparation_mode IS NOT NULL THEN
        IF NEW.stage_preparation_max_source_bytes IS NULL OR NEW.stage_preparation_max_source_bytes <= 0
            OR NEW.stage_preparation_allowed_mime_types IS NULL
            OR jsonb_typeof(NEW.stage_preparation_allowed_mime_types) IS DISTINCT FROM 'array'
            OR jsonb_array_length(NEW.stage_preparation_allowed_mime_types) NOT BETWEEN 1 AND 128 THEN
            RAISE EXCEPTION 'Worker Stage preparation requires its exact source policy'
                USING ERRCODE = '23514';
        END IF;
        SELECT jsonb_agg(value ORDER BY value COLLATE "C") INTO canonical_mime_types
            FROM (SELECT DISTINCT value FROM jsonb_array_elements_text(NEW.stage_preparation_allowed_mime_types)
                WHERE value ~ '^[!-~]{1,128}$') mime;
        IF canonical_mime_types IS DISTINCT FROM NEW.stage_preparation_allowed_mime_types THEN
            RAISE EXCEPTION 'Worker Stage preparation requires canonical MIME policy'
                USING ERRCODE = '23514';
        END IF;
    END IF;
    RETURN NEW;
END
$$;

DROP TRIGGER worker_registry_immutable_stage_preparation ON worker_registry;
CREATE TRIGGER worker_registry_immutable_stage_preparation
BEFORE INSERT OR UPDATE OF admission_domain_id, incarnation_id, stage_preparation_mode,
    stage_preparation_backend_sha256, stage_preparation_max_source_bytes, stage_preparation_allowed_mime_types
ON worker_registry
FOR EACH ROW EXECUTE FUNCTION require_immutable_worker_stage_preparation();
