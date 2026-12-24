-- Preserve revision identities, not label payloads, in the original immutable publication root.
ALTER TABLE training_dataset_external_media_roots
    ADD COLUMN derivation_recipe_sha256 VARCHAR(64)
        CHECK (derivation_recipe_sha256 IS NULL OR derivation_recipe_sha256 ~ '^[a-f0-9]{64}$'),
    ADD COLUMN derivation_previous_version BIGINT;

ALTER TABLE training_dataset_external_media_roots
    ADD CONSTRAINT external_media_derivation_backward CHECK (
        derivation_previous_version IS NULL
        OR (derivation_recipe_sha256 IS NOT NULL AND derivation_previous_version > 0
            AND derivation_previous_version < version)),
    ADD CONSTRAINT external_media_derivation_predecessor FOREIGN KEY (
        tenant_id,catalog_name,schema_name,dataset_name,derivation_previous_version
    ) REFERENCES training_dataset_external_media_roots (
        tenant_id,catalog_name,schema_name,dataset_name,version
    );

CREATE UNIQUE INDEX external_media_derivation_initial_revision
    ON training_dataset_external_media_roots (tenant_id,catalog_name,schema_name,dataset_name)
    WHERE derivation_recipe_sha256 IS NOT NULL AND derivation_previous_version IS NULL;

CREATE UNIQUE INDEX external_media_derivation_single_successor
    ON training_dataset_external_media_roots
        (tenant_id,catalog_name,schema_name,dataset_name,derivation_previous_version)
    WHERE derivation_previous_version IS NOT NULL;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM training_dataset_external_media_roots root
        JOIN training_dataset_versions v USING (tenant_id,catalog_name,schema_name,dataset_name,version)
        WHERE v.definition_json ? 'external_media_derivation'
    ) THEN
        RAISE EXCEPTION 'Existing derived Dataset needs its original immutable revision receipt';
    END IF;
END;
$$;

CREATE FUNCTION guard_dataset_external_media_derivation_chain() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    recipe JSONB;
    predecessor JSONB;
    original_input JSONB;
BEGIN
    SELECT v.definition_json->'external_media_derivation' INTO recipe
    FROM training_dataset_versions v
    WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
        = (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);

    IF (recipe IS NOT NULL) <> (NEW.derivation_recipe_sha256 IS NOT NULL) THEN
        RAISE EXCEPTION 'Declared derived Dataset requires its original immutable recipe receipt';
    END IF;

    IF recipe IS NULL THEN
        RETURN NEW;
    END IF;

    original_input := recipe->'original';
    IF jsonb_typeof(original_input) IS DISTINCT FROM 'object' OR NOT EXISTS (
        SELECT 1 FROM training_dataset_external_media_roots input
        JOIN training_dataset_lifecycle l USING (tenant_id,catalog_name,schema_name,dataset_name,version)
        WHERE input.tenant_id = NEW.tenant_id
          AND input.catalog_name = original_input->>'catalog'
          AND input.schema_name = original_input->>'schema'
          AND input.dataset_name = original_input->>'dataset'
          AND input.version::text = original_input->>'version'
          AND input.root_sha256 = original_input->>'mediaRootSha256'
          AND l.snapshot_manifest_sha256 = original_input->>'manifestSha256'
          AND l.state = 'PUBLISHED' AND l.pin_state = 'PINNED'
          AND (input.proof_metadata->>'retainThrough')::timestamptz
              >= (NEW.proof_metadata->>'retainThrough')::timestamptz
        FOR SHARE OF input,l
    ) THEN
        RAISE EXCEPTION 'Derived Dataset lost its exact published retained input';
    END IF;

    predecessor := recipe->'supersedes';
    IF predecessor IS NULL OR jsonb_typeof(predecessor) = 'null' THEN
        IF NEW.derivation_previous_version IS NOT NULL THEN
            RAISE EXCEPTION 'The initial derived revision cannot replace an unrelated version';
        END IF;
        RETURN NEW;
    END IF;

    IF jsonb_typeof(predecessor) IS DISTINCT FROM 'object'
        OR predecessor->>'catalog' IS DISTINCT FROM NEW.catalog_name
        OR predecessor->>'schema' IS DISTINCT FROM NEW.schema_name
        OR predecessor->>'dataset' IS DISTINCT FROM NEW.dataset_name
        OR predecessor->>'version' IS DISTINCT FROM NEW.derivation_previous_version::text
        OR NOT EXISTS (
            SELECT 1 FROM training_dataset_external_media_roots prior
            JOIN training_dataset_lifecycle l USING (tenant_id,catalog_name,schema_name,dataset_name,version)
            WHERE (prior.tenant_id,prior.catalog_name,prior.schema_name,prior.dataset_name,prior.version)
                = (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.derivation_previous_version)
              AND prior.derivation_recipe_sha256 IS NOT NULL
              AND prior.root_sha256 = predecessor->>'mediaRootSha256'
              AND l.snapshot_manifest_sha256 = predecessor->>'manifestSha256'
              AND l.state = 'PUBLISHED' AND l.pin_state = 'PINNED'
            FOR SHARE OF prior,l
        ) THEN
        RAISE EXCEPTION 'Derived Dataset must extend its exact published retained predecessor';
    END IF;

    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_dataset_external_media_derivation_chain
    BEFORE INSERT ON training_dataset_external_media_roots
    FOR EACH ROW EXECUTE FUNCTION guard_dataset_external_media_derivation_chain();
