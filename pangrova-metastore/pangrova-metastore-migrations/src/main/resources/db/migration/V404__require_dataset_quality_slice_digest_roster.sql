-- A passing new quality publication must carry the original owner's exact slice digest roster.
-- Historical immutable roots are not updated or reclassified.
CREATE FUNCTION guard_new_dataset_quality_slice_digest() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.quality_decision IS NOT NULL
        AND (jsonb_typeof(NEW.quality_decision->'sliceDigestsSha256') IS DISTINCT FROM 'string'
             OR coalesce(NEW.quality_decision->>'sliceDigestsSha256', '') !~ '^[a-f0-9]{64}$') THEN
        RAISE EXCEPTION 'Dataset quality publication requires its original exact slice digest roster';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_new_dataset_quality_slice_digest
    BEFORE INSERT ON training_dataset_external_media_roots
    FOR EACH ROW EXECUTE FUNCTION guard_new_dataset_quality_slice_digest();
