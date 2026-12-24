-- Pin exact review decisions in the original Dataset publication transaction.
CREATE FUNCTION guard_dataset_external_media_annotations() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    recipe JSONB;
    original_input JSONB;
    approval JSONB;
BEGIN
    SELECT v.definition_json->'external_media_derivation' INTO recipe
    FROM training_dataset_versions v
    WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
        = (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    IF recipe IS NULL OR NOT (recipe ? 'annotationApprovals') THEN
        RETURN NEW;
    END IF;

    IF jsonb_typeof(recipe->'annotationApprovals') IS DISTINCT FROM 'array'
       OR jsonb_array_length(recipe->'annotationApprovals') NOT BETWEEN 1 AND 128 THEN
        RAISE EXCEPTION 'Dataset derivation requires bounded exact original annotation approvals';
    END IF;

    original_input := recipe->'original';
    -- The review writer locks the same version, so a review cannot change mid-publication.
    PERFORM 1 FROM training_dataset_lifecycle original_lifecycle
    JOIN training_dataset_external_media_roots original_root
        USING (tenant_id,catalog_name,schema_name,dataset_name,version)
    WHERE original_lifecycle.tenant_id = NEW.tenant_id
      AND original_lifecycle.catalog_name = original_input->>'catalog'
      AND original_lifecycle.schema_name = original_input->>'schema'
      AND original_lifecycle.dataset_name = original_input->>'dataset'
      AND original_lifecycle.version::text = original_input->>'version'
      AND original_lifecycle.state = 'PUBLISHED' AND original_lifecycle.pin_state = 'PINNED'
      AND original_lifecycle.snapshot_manifest_sha256 = original_input->>'manifestSha256'
      AND original_root.root_sha256 = original_input->>'mediaRootSha256'
    FOR SHARE OF original_lifecycle,original_root;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Dataset derivation lost its exact review source';
    END IF;

    IF (SELECT COUNT(DISTINCT value->>'annotationId') FROM jsonb_array_elements(recipe->'annotationApprovals'))
         <> jsonb_array_length(recipe->'annotationApprovals') THEN
        RAISE EXCEPTION 'Dataset derivation annotation approvals must be distinct';
    END IF;

    FOR approval IN SELECT value FROM jsonb_array_elements(recipe->'annotationApprovals') LOOP
        IF NOT EXISTS (
            SELECT 1 FROM training_dataset_external_media_annotation_events approved
            WHERE approved.tenant_id = NEW.tenant_id
              AND approved.catalog_name = original_input->>'catalog'
              AND approved.schema_name = original_input->>'schema'
              AND approved.dataset_name = original_input->>'dataset'
              AND approved.version::text = original_input->>'version'
              AND approved.manifest_sha256 = original_input->>'manifestSha256'
              AND approved.media_root_sha256 = original_input->>'mediaRootSha256'
              AND approved.annotation_id::text = approval->>'annotationId'
              AND approved.event_id::text = approval->>'eventId'
              AND approved.annotation_sha256 = approval->>'annotationSha256'
              AND approved.action = 'APPROVE'
              AND NOT EXISTS (
                  SELECT 1 FROM training_dataset_external_media_annotation_events successor
                  WHERE (successor.tenant_id,successor.catalog_name,successor.schema_name,successor.dataset_name,
                         successor.version,successor.previous_event_id)
                       = (approved.tenant_id,approved.catalog_name,approved.schema_name,approved.dataset_name,
                          approved.version,approved.event_id)
              )
        ) THEN
            RAISE EXCEPTION 'Dataset derivation references no current exact original annotation approval';
        END IF;
    END LOOP;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_dataset_external_media_annotations
    BEFORE INSERT ON training_dataset_external_media_roots
    FOR EACH ROW EXECUTE FUNCTION guard_dataset_external_media_annotations();
