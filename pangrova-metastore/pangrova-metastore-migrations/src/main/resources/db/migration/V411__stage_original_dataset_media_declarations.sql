-- Original Dataset lifecycle owns declaration pages before the root exists. No
-- provider proof is fabricated and historical roots and their bytes are unchanged.
-- Upgrade requires quiescing old Dataset publishers before permitting new enrollment.
ALTER TABLE training_dataset_lifecycle ADD COLUMN external_media_intake_required BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE training_dataset_external_media_pages
    ADD COLUMN declaration JSONB,
    ADD COLUMN declaration_sha256 VARCHAR(64),
    ALTER COLUMN members DROP NOT NULL,
    ALTER COLUMN page_sha256 DROP NOT NULL;
ALTER TABLE training_dataset_external_media_pages ADD CONSTRAINT dataset_media_declaration_pair CHECK (
    (declaration IS NULL AND declaration_sha256 IS NULL)
    OR (declaration IS NOT NULL AND declaration_sha256 IS NOT NULL
        AND jsonb_typeof(declaration)='object' AND jsonb_typeof(declaration->'members')='array'
        AND jsonb_array_length(declaration->'members') BETWEEN 1 AND 8
        AND octet_length(declaration::text)<=65536
        AND declaration_sha256=encode(sha256(convert_to(declaration::text,'UTF8')),'hex')));
ALTER TABLE training_dataset_external_media_pages ADD CONSTRAINT dataset_media_verified_page_pair CHECK (
    (members IS NULL AND page_sha256 IS NULL AND declaration IS NOT NULL)
    OR (members IS NOT NULL AND page_sha256 IS NOT NULL));

DO $$
DECLARE original_fk text;
BEGIN
    SELECT conname INTO STRICT original_fk FROM pg_constraint
        WHERE contype='f' AND conrelid='training_dataset_external_media_pages'::regclass
            AND confrelid='training_dataset_external_media_roots'::regclass;
    EXECUTE format('ALTER TABLE training_dataset_external_media_pages DROP CONSTRAINT %I',original_fk);
END $$;
ALTER TABLE training_dataset_external_media_pages ADD CONSTRAINT dataset_media_pages_original_owner
    FOREIGN KEY (tenant_id,catalog_name,schema_name,dataset_name,version)
    REFERENCES training_dataset_lifecycle (tenant_id,catalog_name,schema_name,dataset_name,version);

CREATE FUNCTION guard_dataset_media_intake_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.external_media_intake_required AND NOT NEW.external_media_intake_required THEN
        RAISE EXCEPTION 'Original Dataset media intake cannot be removed';
    END IF;
    IF NOT OLD.external_media_intake_required AND NEW.external_media_intake_required
        AND (OLD.state<>'DEFINED' OR OLD.pin_state<>'ABSENT' OR NOT EXISTS (
            SELECT 1 FROM training_dataset_versions v
            WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
                =(OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version)
                AND jsonb_typeof(v.definition_json#>'{external_media,members}')='array'
        )) THEN RAISE EXCEPTION 'Media intake requires its original immutable Dataset definition'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_dataset_media_intake_owner
    BEFORE UPDATE OF external_media_intake_required ON training_dataset_lifecycle
    FOR EACH ROW EXECUTE FUNCTION guard_dataset_media_intake_owner();

CREATE OR REPLACE FUNCTION guard_dataset_external_media_page() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    original_definition jsonb;
    declared_page jsonb;
    managed_page jsonb;
    intake_required boolean;
BEGIN
    IF TG_OP NOT IN ('INSERT','UPDATE') THEN
        RAISE EXCEPTION 'Dataset external media page is immutable';
    END IF;
    IF TG_OP='UPDATE' AND (OLD.members IS NOT NULL OR OLD.declaration IS NULL OR NEW.members IS NULL
        OR (to_jsonb(OLD)-'members'-'page_sha256') IS DISTINCT FROM (to_jsonb(NEW)-'members'-'page_sha256')) THEN
        RAISE EXCEPTION 'Dataset external media page is immutable';
    END IF;
    SELECT l.external_media_intake_required INTO STRICT intake_required
        FROM training_dataset_lifecycle l
        WHERE (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
        FOR SHARE;
    IF NEW.members IS NULL THEN
        IF NOT intake_required OR TG_OP<>'INSERT' OR NOT EXISTS (
            SELECT 1 FROM training_dataset_lifecycle l
            WHERE (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
                =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
                AND l.state='DEFINED' AND l.pin_state='ABSENT') THEN
            RAISE EXCEPTION 'External media declaration must belong to its original unsealed Dataset owner';
        END IF;
        SELECT v.definition_json->'external_media' INTO STRICT original_definition
        FROM training_dataset_versions v
        WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
        SELECT jsonb_build_object('members',jsonb_agg(member ORDER BY position)),
            jsonb_object_agg(member->>'memberId',original_definition->'managedPublications'->(member->>'memberId'))
                FILTER (WHERE jsonb_exists(COALESCE(original_definition->'managedPublications','{}'::jsonb),
                    member->>'memberId'))
        INTO declared_page, managed_page
        FROM jsonb_array_elements(original_definition->'members') WITH ORDINALITY AS entry(member,position)
        WHERE position>NEW.ordinal*8 AND position<=(NEW.ordinal+1)*8;
        IF managed_page IS NOT NULL THEN
            declared_page:=declared_page||jsonb_build_object('managedPublications',managed_page);
        END IF;
        IF NEW.declaration IS DISTINCT FROM declared_page THEN
            RAISE EXCEPTION 'Media declaration page differs from its immutable original roster';
        END IF;
        RETURN NEW;
    END IF;
    IF (intake_required AND (TG_OP<>'UPDATE' OR NEW.declaration IS NULL))
        OR (NOT intake_required AND (TG_OP<>'INSERT' OR NEW.declaration IS NOT NULL))
        OR NOT EXISTS (SELECT 1 FROM training_dataset_lifecycle l
            JOIN training_dataset_external_media_roots r USING (tenant_id,catalog_name,schema_name,dataset_name,version)
            WHERE (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
                = (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
                AND l.state='PUBLISHING' AND l.pin_state='PINNED'
                AND NEW.ordinal*8<(r.proof_metadata->>'memberCount')::integer
                AND jsonb_array_length(NEW.members)=LEAST(8,(r.proof_metadata->>'memberCount')::integer-NEW.ordinal*8)
                AND r.page_sha256s[NEW.ordinal+1]=NEW.page_sha256
            FOR SHARE OF l) THEN
        RAISE EXCEPTION 'External media page must match its original publishing root commitment';
    END IF;
    RETURN NEW;
END $$;
CREATE OR REPLACE FUNCTION require_published_dataset_external_media_root() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state = 'PUBLISHED' AND EXISTS (SELECT 1 FROM training_dataset_versions v
        WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
            = (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
          AND v.definition_json ? 'external_media'
          AND NOT EXISTS (SELECT 1 FROM training_dataset_external_media_roots r
            WHERE (r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version)
                = (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
              AND r.definition_sha256 = v.definition_sha256
              AND (r.proof_metadata->>'memberCount')::integer =
                  jsonb_array_length(v.definition_json->'external_media'->'members')
              AND (SELECT count(*) FROM training_dataset_external_media_pages p
                    WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)
                      = (r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version)
                      AND p.members IS NOT NULL AND p.page_sha256 IS NOT NULL)
                  = ((r.proof_metadata->>'memberCount')::integer + 7) / 8)) THEN
        RAISE EXCEPTION 'Published Dataset lacks its exact external media proof pages';
    END IF;
    RETURN NEW;
END;
$$;
