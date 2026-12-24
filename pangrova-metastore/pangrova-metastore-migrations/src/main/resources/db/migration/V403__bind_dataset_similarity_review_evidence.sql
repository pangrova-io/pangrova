-- The retained media root is the only owner of the passing decision.
-- No external report payload or model is stored by PostgreSQL.
CREATE FUNCTION guard_dataset_similarity_review_evidence() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    expected_review JSONB;
    observed_review JSONB := NEW.quality_decision->'similarityEvidence';
BEGIN
    SELECT v.definition_json->'external_media_quality'->'similarityEvidence' INTO expected_review
        FROM training_dataset_versions v
        WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
            = (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    IF expected_review IS DISTINCT FROM observed_review THEN
        RAISE EXCEPTION 'Similarity review evidence differs from its original Dataset policy';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_dataset_similarity_review_evidence
    BEFORE INSERT OR UPDATE OF quality_decision ON training_dataset_external_media_roots
    FOR EACH ROW EXECUTE FUNCTION guard_dataset_similarity_review_evidence();
