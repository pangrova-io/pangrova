-- Explicit old-approval withdrawal is not a successor of the current content review.
ALTER TABLE training_dataset_external_media_annotation_events
    ADD COLUMN withdrawn_approval_event_id UUID,
    ADD CHECK (withdrawn_approval_event_id IS NULL OR
        (action = 'WITHDRAW' AND withdrawn_approval_event_id <> event_id
         AND withdrawn_approval_event_id <> previous_event_id)),
    ADD FOREIGN KEY (tenant_id,catalog_name,schema_name,dataset_name,version,annotation_id,
                     withdrawn_approval_event_id)
        REFERENCES training_dataset_external_media_annotation_events
            (tenant_id,catalog_name,schema_name,dataset_name,version,annotation_id,event_id);

CREATE UNIQUE INDEX dataset_media_annotation_linear_successor
    ON training_dataset_external_media_annotation_events
        (tenant_id,catalog_name,schema_name,dataset_name,version,previous_event_id)
    WHERE previous_event_id IS NOT NULL AND withdrawn_approval_event_id IS NULL;
DROP INDEX dataset_media_annotation_successor;

CREATE UNIQUE INDEX dataset_media_annotation_one_withdrawal
    ON training_dataset_external_media_annotation_events
        (tenant_id,catalog_name,schema_name,dataset_name,version,
         COALESCE(withdrawn_approval_event_id,previous_event_id))
    WHERE action = 'WITHDRAW';

CREATE FUNCTION dataset_external_media_approval_withdrawn(
    approved training_dataset_external_media_annotation_events
) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS (
        SELECT 1 FROM training_dataset_external_media_annotation_events withdrawn
        WHERE (withdrawn.tenant_id,withdrawn.catalog_name,withdrawn.schema_name,withdrawn.dataset_name,
               withdrawn.version) =
              (approved.tenant_id,approved.catalog_name,approved.schema_name,approved.dataset_name,approved.version)
          AND withdrawn.action = 'WITHDRAW'
          AND COALESCE(withdrawn.withdrawn_approval_event_id,withdrawn.previous_event_id) = approved.event_id
    );
$$;

-- Pin exact review decisions in the original Dataset publication transaction.
CREATE OR REPLACE FUNCTION guard_dataset_external_media_annotations() RETURNS trigger LANGUAGE plpgsql AS $$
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
              AND NOT dataset_external_media_approval_withdrawn(approved)
              AND NOT EXISTS (
                  SELECT 1 FROM training_dataset_external_media_annotation_events successor
                  WHERE successor.withdrawn_approval_event_id IS NULL
                    AND (successor.tenant_id,successor.catalog_name,successor.schema_name,successor.dataset_name,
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

-- Follow only data ancestry, not the audit predecessor of an independent corrected output.
-- A missing/replaced/expired ancestor or excessive depth is never evidence for delivery.
CREATE FUNCTION dataset_external_media_approval_chain_available(
    target_tenant text, target_catalog text, target_schema text, target_dataset text,
    target_version bigint, requested_manifest text, requested_at timestamptz
) RETURNS boolean LANGUAGE sql STABLE AS $$
    WITH RECURSIVE lineage(catalog_name,schema_name,dataset_name,version,manifest,root,depth) AS (
        SELECT target_catalog,target_schema,target_dataset,target_version,requested_manifest,NULL::text,0
        UNION ALL
        SELECT original->>'catalog',original->>'schema',original->>'dataset',(original->>'version')::bigint,
            original->>'manifestSha256',original->>'mediaRootSha256',lineage.depth+1
        FROM lineage
        JOIN training_dataset_versions version
            ON (version.tenant_id,version.catalog_name,version.schema_name,version.dataset_name,version.version)
             = (target_tenant,lineage.catalog_name,lineage.schema_name,lineage.dataset_name,lineage.version)
        CROSS JOIN LATERAL
            (SELECT version.definition_json->'external_media_derivation'->'original' AS original) input
        WHERE input.original IS NOT NULL AND lineage.depth < 16
    )
    SELECT COALESCE(bool_and((
        l.state = 'PUBLISHED' AND l.pin_state = 'PINNED' AND l.retention_until > requested_at
        AND l.snapshot_manifest_sha256 = lineage.manifest
        AND r.root_sha256 IS NOT NULL AND (lineage.root IS NULL OR lineage.root = r.root_sha256)
        AND (lineage.depth < 16 OR NOT (v.definition_json ? 'external_media_derivation'))
        AND NOT EXISTS (
            SELECT 1 FROM jsonb_array_elements(COALESCE(recipe.value->'annotationApprovals','[]'::jsonb)) approval
            WHERE NOT EXISTS (
                SELECT 1 FROM training_dataset_external_media_annotation_events a
                WHERE a.tenant_id = target_tenant AND a.catalog_name = recipe.value->'original'->>'catalog'
                  AND a.schema_name = recipe.value->'original'->>'schema'
                  AND a.dataset_name = recipe.value->'original'->>'dataset'
                  AND a.version = (recipe.value->'original'->>'version')::bigint
                  AND a.manifest_sha256 = recipe.value->'original'->>'manifestSha256'
                  AND a.media_root_sha256 = recipe.value->'original'->>'mediaRootSha256'
                  AND a.annotation_id::text = approval->>'annotationId'
                  AND a.event_id::text = approval->>'eventId'
                  AND a.annotation_sha256 = approval->>'annotationSha256'
                  AND a.action = 'APPROVE' AND NOT dataset_external_media_approval_withdrawn(a)
            )
        )
    ) IS TRUE), FALSE)
    FROM lineage
    LEFT JOIN training_dataset_versions v
        ON (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
         = (target_tenant,lineage.catalog_name,lineage.schema_name,lineage.dataset_name,lineage.version)
    LEFT JOIN training_dataset_lifecycle l
        ON (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
         = (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
    LEFT JOIN training_dataset_external_media_roots r
        ON (r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version)
         = (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
    CROSS JOIN LATERAL (SELECT v.definition_json->'external_media_derivation' AS value) recipe;
$$;
