-- The sealed declaration root, not a second member roster, commits all output member IDs,
-- object checksums and exact extents. The original V395/V398 and V420 owners remain authoritative.
CREATE FUNCTION require_dataset_paged_derived_complete_output_page() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE document jsonb;
DECLARE recipe jsonb;
DECLARE member jsonb;
BEGIN
    SELECT v.definition_json INTO STRICT document FROM training_dataset_versions v
        WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    recipe:=document->'external_media_derivation';
    IF recipe IS NULL OR document#>>'{external_media,format}' IS DISTINCT FROM 'dataset-media-declarations-v2' THEN
        RETURN NEW;
    END IF;
    IF recipe->'outputDeclaration' IS DISTINCT FROM document->'external_media'
        OR recipe ? 'outputMembers' OR recipe ? 'nativeGeneratedValue' THEN
        RAISE EXCEPTION 'Derived paged output must reference its original exact declaration commitment';
    END IF;
    FOR member IN SELECT value FROM jsonb_array_elements(COALESCE(NEW.declaration->'members','[]'::jsonb)) LOOP
        IF member->>'offset' IS DISTINCT FROM '0' OR member->>'length' IS NULL
            OR (member->>'length')::numeric<=0
            OR member->>'length' IS DISTINCT FROM member#>>'{object,sizeBytes}' THEN
            RAISE EXCEPTION 'Derived paged declaration requires complete nonempty output objects';
        END IF;
    END LOOP;
    FOR member IN SELECT value FROM jsonb_array_elements(COALESCE(NEW.members,'[]'::jsonb)) LOOP
        IF member->>'offset' IS DISTINCT FROM '0' OR member->>'length' IS NULL
            OR (member->>'length')::numeric<=0
            OR member->>'length' IS DISTINCT FROM member#>>'{object,sizeBytes}' THEN
            RAISE EXCEPTION 'Derived paged Worker proof requires complete nonempty output objects';
        END IF;
    END LOOP;
    RETURN NEW;
END $$;
CREATE TRIGGER require_dataset_paged_derived_complete_output_page
    BEFORE INSERT OR UPDATE OF declaration,members ON training_dataset_external_media_pages
    FOR EACH ROW EXECUTE FUNCTION require_dataset_paged_derived_complete_output_page();

CREATE FUNCTION guard_dataset_paged_derived_output_root() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE document jsonb;
DECLARE recipe jsonb;
DECLARE observed_schema varchar(64);
BEGIN
    SELECT v.definition_json,l.output_schema_sha256 INTO STRICT document,observed_schema
        FROM training_dataset_versions v JOIN training_dataset_lifecycle l
            USING(tenant_id,catalog_name,schema_name,dataset_name,version)
        WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    recipe:=document->'external_media_derivation';
    IF recipe IS NULL OR document#>>'{external_media,format}' IS DISTINCT FROM 'dataset-media-declarations-v2' THEN
        RETURN NEW;
    END IF;
    IF recipe->'outputDeclaration' IS DISTINCT FROM document->'external_media'
        OR recipe ? 'outputMembers' OR recipe ? 'nativeGeneratedValue'
        OR recipe->>'outputSchemaSha256' IS DISTINCT FROM observed_schema
        OR NEW.derivation_recipe_sha256 IS NULL OR NEW.page_merkle_sha256 IS NULL
        OR NEW.proof_metadata->>'memberCount' IS DISTINCT FROM document#>>'{external_media,memberCount}' THEN
        RAISE EXCEPTION 'Derived paged output root requires its exact original recipe and schema';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_dataset_paged_derived_output_root BEFORE INSERT ON training_dataset_external_media_roots
    FOR EACH ROW EXECUTE FUNCTION guard_dataset_paged_derived_output_root();
