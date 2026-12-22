-- Metadata-only passing evidence is part of the original immutable external-media root.
-- Old roots have no quality policy. Never manufacture an approval for an existing root.
ALTER TABLE training_dataset_external_media_roots ADD COLUMN quality_decision JSONB;

ALTER TABLE training_dataset_external_media_roots ADD CONSTRAINT external_media_quality_decision_is_bounded
    CHECK (quality_decision IS NULL
           OR (jsonb_typeof(quality_decision) = 'object' AND octet_length(quality_decision::text) <= 4096));

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM training_dataset_external_media_roots root
        JOIN training_dataset_versions v USING (tenant_id,catalog_name,schema_name,dataset_name,version)
        WHERE v.definition_json ? 'external_media_quality'
    ) THEN
        RAISE EXCEPTION 'Existing quality-enabled Dataset needs its original passing media quality decision';
    END IF;
END;
$$;

CREATE FUNCTION guard_dataset_external_media_quality_decision() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    expected_policy JSONB;
    decision JSONB := NEW.quality_decision;
    expected_uses JSONB;
    measured_uses JSONB;
    expected_splits JSONB;
BEGIN
    SELECT v.definition_json->'external_media_quality' INTO expected_policy
        FROM training_dataset_versions v
        WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
            = (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);

    IF (expected_policy IS NOT NULL) <> (decision IS NOT NULL) THEN
        RAISE EXCEPTION 'Declared external media quality requires its original passing decision';
    END IF;

    IF decision IS NOT NULL AND (
        jsonb_typeof(decision) IS DISTINCT FROM 'object'
        OR decision->>'algorithm' IS DISTINCT FROM 'dataset-media-exact-v1'
        OR decision->>'definitionSha256' IS DISTINCT FROM NEW.definition_sha256
        OR decision->>'proofRootSha256' IS DISTINCT FROM NEW.root_sha256
        OR coalesce(decision->>'policySha256','') !~ '^[a-f0-9]{64}$'
        OR jsonb_typeof(decision->'allowedUses') IS DISTINCT FROM 'array'
        OR jsonb_typeof(decision->'splitCounts') IS DISTINCT FROM 'object'
    ) THEN
        RAISE EXCEPTION 'External media quality decision differs from its original immutable proof';
    END IF;

    IF decision IS NOT NULL THEN
        SELECT jsonb_agg(to_jsonb(use_name) ORDER BY use_name) INTO expected_uses
            FROM jsonb_array_elements_text(expected_policy->'allowedUses') AS usage(use_name);
        SELECT jsonb_agg(to_jsonb(use_name) ORDER BY use_name) INTO measured_uses
            FROM jsonb_array_elements_text(decision->'allowedUses') AS usage(use_name);
        SELECT jsonb_object_agg(split, members) INTO expected_splits
            FROM (SELECT item->>'split' AS split, count(*) AS members
                    FROM jsonb_array_elements(expected_policy->'assignments') AS item
                    GROUP BY item->>'split') AS counts;
        IF expected_uses IS NULL OR expected_uses IS DISTINCT FROM measured_uses
            OR expected_splits IS NULL OR expected_splits IS DISTINCT FROM decision->'splitCounts' THEN
            RAISE EXCEPTION 'External media quality decision does not match its immutable policy';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_dataset_external_media_quality_decision
    BEFORE INSERT ON training_dataset_external_media_roots
    FOR EACH ROW EXECUTE FUNCTION guard_dataset_external_media_quality_decision();
