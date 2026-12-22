-- Do not turn an independently reviewed cohort's declared split into a caller-supplied decision.
CREATE FUNCTION guard_frozen_media_cohort_publication() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    policy JSONB;
    cohort JSONB;
    declared_count INTEGER;
    matched_count INTEGER;
    split_count INTEGER;
BEGIN
    SELECT definition_json->'external_media_quality' INTO policy
        FROM training_dataset_versions
        WHERE (tenant_id,catalog_name,schema_name,dataset_name,version)
            = (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);

    IF policy IS NULL OR NOT (policy ? 'cohorts') THEN
        RETURN NEW;
    END IF;
    IF jsonb_typeof(policy->'cohorts') IS DISTINCT FROM 'array'
            OR jsonb_array_length(policy->'cohorts') NOT BETWEEN 1 AND 128 THEN
        RAISE EXCEPTION 'Frozen media publication requires bounded reviewed cohorts';
    END IF;
    IF (SELECT count(DISTINCT cohort_item->>'id') FROM jsonb_array_elements(policy->'cohorts') cohort_item)
            <> jsonb_array_length(policy->'cohorts') THEN
        RAISE EXCEPTION 'Frozen media cohort identities must be distinct';
    END IF;
    FOR cohort IN SELECT value FROM jsonb_array_elements(policy->'cohorts') LOOP
        IF jsonb_typeof(cohort->'members') IS DISTINCT FROM 'array'
                OR coalesce(cohort->>'kind','') NOT IN ('DOCUMENT','EPISODE','DRIVE','REVIEWED_NEAR_DUPLICATE')
                OR coalesce(cohort->>'evidenceSha256','') !~ '^[a-f0-9]{64}$' THEN
            RAISE EXCEPTION 'Invalid original frozen media cohort';
        END IF;
        SELECT count(DISTINCT value) INTO declared_count FROM jsonb_array_elements_text(cohort->'members');
        IF declared_count NOT BETWEEN 2 AND 128 OR declared_count <> jsonb_array_length(cohort->'members') THEN
            RAISE EXCEPTION 'Frozen media cohort members must be distinct and bounded';
        END IF;
        SELECT count(DISTINCT assignment->>'memberId'), count(DISTINCT assignment->>'split')
            INTO matched_count, split_count
        FROM jsonb_array_elements(policy->'assignments') assignment
        WHERE EXISTS(
            SELECT 1 FROM jsonb_array_elements_text(cohort->'members') member
            WHERE member = assignment->>'memberId'
        );
        IF matched_count <> declared_count OR split_count <> 1 THEN
            RAISE EXCEPTION 'Frozen media cohort crosses splits or its original membership';
        END IF;
    END LOOP;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_frozen_media_cohort_publication
    BEFORE INSERT ON training_dataset_external_media_roots
    FOR EACH ROW EXECUTE FUNCTION guard_frozen_media_cohort_publication();
