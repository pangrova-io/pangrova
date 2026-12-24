-- The original Dataset media declaration page owns its optional quality assignment declaration.
-- This migration admits only immutable bounded declarations, not a passing quality result.
ALTER TABLE training_dataset_external_media_pages
    ADD COLUMN quality_wire TEXT,
    ADD COLUMN quality_leaf_sha256 VARCHAR(64),
    ADD COLUMN quality_siblings TEXT[],
    ADD CONSTRAINT chk_dataset_paged_quality_declaration CHECK (
        (quality_wire IS NULL AND quality_leaf_sha256 IS NULL AND quality_siblings IS NULL)
        OR (declaration_wire IS NOT NULL AND quality_wire IS NOT NULL AND octet_length(quality_wire)<=65536
            AND quality_leaf_sha256 IS NOT NULL AND quality_leaf_sha256 ~ '^[a-f0-9]{64}$'
            AND quality_siblings IS NOT NULL AND cardinality(quality_siblings)<=24));

CREATE FUNCTION require_dataset_quality_assignment_membership(page training_dataset_external_media_pages,
        header jsonb) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    total integer:=(header->>'memberCount')::integer;
    pages integer:=(total+7)/8;
    width integer:=1;
    depth integer:=0;
    step integer;
    sibling bytea;
    current_hash bytea;
    empty_hash bytea:=sha256(decode('09','hex'));
    payload jsonb:=page.quality_wire::jsonb;
BEGIN
    WHILE width<pages LOOP width:=width*2; depth:=depth+1; END LOOP;
    IF total IS NULL OR total<1 OR total>100000000 OR page.ordinal>=pages
        OR page.quality_wire IS NULL OR page.quality_siblings IS NULL
        OR cardinality(page.quality_siblings)<>depth
        OR COALESCE(array_lower(page.quality_siblings,1),1)<>1
        OR jsonb_typeof(payload) IS DISTINCT FROM 'object'
        OR NOT (payload ? 'assignments') OR (payload-'assignments')<>'{}'::jsonb
        OR jsonb_typeof(payload->'assignments') IS DISTINCT FROM 'array'
        OR jsonb_array_length(payload->'assignments')<>LEAST(8,total-page.ordinal*8)
        OR jsonb_array_length(payload->'assignments')<>jsonb_array_length(page.declaration->'members')
        OR header->>'rootSha256' IS NULL OR header->>'rootSha256' !~ '^[a-f0-9]{64}$' THEN
        RAISE EXCEPTION 'Paged quality declaration differs from its immutable original shape';
    END IF;
    IF EXISTS(SELECT 1 FROM jsonb_array_elements(payload->'assignments') WITH ORDINALITY a(value,position)
        JOIN jsonb_array_elements(page.declaration->'members') WITH ORDINALITY m(value,position) USING(position)
        WHERE jsonb_typeof(a.value) IS DISTINCT FROM 'object'
            OR NOT (a.value ?& ARRAY['memberId','groupId','split'])
            OR (a.value-ARRAY['memberId','groupId','split'])<>'{}'::jsonb
            OR jsonb_typeof(a.value->'memberId') IS DISTINCT FROM 'string'
            OR a.value->>'memberId' IS DISTINCT FROM m.value->>'memberId'
            OR jsonb_typeof(a.value->'groupId') IS DISTINCT FROM 'string'
            OR btrim(a.value->>'groupId')='' OR octet_length(a.value->>'groupId')>128
            OR jsonb_typeof(a.value->'split') IS DISTINCT FROM 'string'
            OR a.value->>'split' NOT IN ('TRAIN','VALIDATION','TEST')) THEN
        RAISE EXCEPTION 'Paged quality must cover its exact original media page';
    END IF;
    current_hash:=sha256(decode('07','hex')||int4send(page.ordinal)
        ||int4send(jsonb_array_length(payload->'assignments'))||sha256(convert_to(page.quality_wire,'UTF8')));
    IF encode(current_hash,'hex') IS DISTINCT FROM page.quality_leaf_sha256 THEN
        RAISE EXCEPTION 'Paged quality leaf differs from its canonical bytes';
    END IF;
    FOR step IN 0..depth-1 LOOP
        IF page.quality_siblings[step+1] IS NULL OR page.quality_siblings[step+1] !~ '^[a-f0-9]{64}$' THEN
            RAISE EXCEPTION 'Invalid paged quality membership digest';
        END IF;
        sibling:=decode(page.quality_siblings[step+1],'hex');
        IF ((((page.ordinal>>step)#1)<<step)>=pages) AND sibling<>empty_hash THEN
            RAISE EXCEPTION 'Paged quality commitment has noncanonical padding';
        END IF;
        IF ((page.ordinal>>step)&1)=0 THEN
            current_hash:=sha256(decode('08','hex')||current_hash||sibling);
        ELSE
            current_hash:=sha256(decode('08','hex')||sibling||current_hash);
        END IF;
        empty_hash:=sha256(decode('08','hex')||empty_hash||empty_hash);
    END LOOP;
    IF encode(current_hash,'hex') IS DISTINCT FROM header->>'rootSha256' THEN
        RAISE EXCEPTION 'Paged quality page does not belong to its original policy root';
    END IF;
END $$;

CREATE FUNCTION guard_original_paged_quality_assignment() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE definition jsonb; quality jsonb;
BEGIN
    IF TG_OP='UPDATE' THEN
        IF (NEW.quality_wire,NEW.quality_leaf_sha256,NEW.quality_siblings)
            IS DISTINCT FROM (OLD.quality_wire,OLD.quality_leaf_sha256,OLD.quality_siblings) THEN
            RAISE EXCEPTION 'Original paged quality declaration is immutable';
        END IF;
        RETURN NEW;
    END IF;
    SELECT definition_json INTO STRICT definition FROM training_dataset_versions v
        WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    quality:=definition->'external_media_quality';
    IF quality->>'format'='dataset-media-quality-declarations-v2' THEN
        IF definition#>>'{external_media,format}' IS DISTINCT FROM 'dataset-media-declarations-v2'
            OR (quality->>'memberCount')::integer IS DISTINCT FROM (definition#>>'{external_media,memberCount}')::integer
            OR NEW.declaration_wire IS NULL OR NEW.quality_wire IS NULL OR NEW.members IS NOT NULL THEN
            RAISE EXCEPTION 'Original paged quality requires one matching unsealed media declaration';
        END IF;
        PERFORM require_dataset_quality_assignment_membership(NEW,quality);
    ELSIF NEW.quality_wire IS NOT NULL OR NEW.quality_leaf_sha256 IS NOT NULL OR NEW.quality_siblings IS NOT NULL THEN
        RAISE EXCEPTION 'Original media page has no admitted paged quality declaration';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_original_paged_quality_assignment
    BEFORE INSERT OR UPDATE OF quality_wire,quality_leaf_sha256,quality_siblings
    ON training_dataset_external_media_pages FOR EACH ROW
    EXECUTE FUNCTION guard_original_paged_quality_assignment();

-- Until the independent global quality verification and its original root receipt are implemented,
-- neither an old writer nor a forged declaration can start or publish this new quality format.
CREATE FUNCTION require_paged_quality_independent_verification() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state IN ('PUBLISHING','PUBLISHED') AND NEW.state IS DISTINCT FROM OLD.state
        AND EXISTS(SELECT 1 FROM training_dataset_versions v
            WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
                =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
                AND v.definition_json#>>'{external_media_quality,format}'='dataset-media-quality-declarations-v2') THEN
        RAISE EXCEPTION 'Paged quality declaration requires its complete independent verified publication';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER require_paged_quality_independent_verification
    BEFORE UPDATE OF state ON training_dataset_lifecycle FOR EACH ROW
    EXECUTE FUNCTION require_paged_quality_independent_verification();
