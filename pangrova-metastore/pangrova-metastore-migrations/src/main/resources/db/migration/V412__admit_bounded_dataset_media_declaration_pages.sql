-- Large declarations use the same owner/page relation and one immutable original root.
-- Admission is ordered and bounded; no unverified proof is exposed to a consumer.
ALTER TABLE training_dataset_external_media_pages
    DROP CONSTRAINT training_dataset_external_media_pages_ordinal_check,
    ADD CONSTRAINT training_dataset_external_media_pages_ordinal_check
        CHECK (ordinal>=0 AND ordinal<12500000),
    ADD COLUMN declaration_wire TEXT,
    ADD COLUMN declaration_leaf_sha256 VARCHAR(64),
    ADD COLUMN declared_siblings TEXT[];
ALTER TABLE training_dataset_external_media_pages ADD CONSTRAINT dataset_media_declaration_membership CHECK (
    (declaration_wire IS NULL AND declaration_leaf_sha256 IS NULL AND declared_siblings IS NULL)
    OR (declaration_wire IS NOT NULL AND declaration_leaf_sha256 ~ '^[a-f0-9]{64}$'
        AND declared_siblings IS NOT NULL AND cardinality(declared_siblings)<=24
        AND octet_length(declaration_wire)<=65536 AND declaration_wire::jsonb=declaration));
ALTER TABLE training_dataset_lifecycle
    ADD COLUMN media_declared_pages INTEGER NOT NULL DEFAULT 0 CHECK(media_declared_pages BETWEEN 0 AND 12500000),
    ADD COLUMN media_last_declared_member TEXT;
-- Existing pre-root durable declarations derive their exact progress without adding a proof.
UPDATE training_dataset_lifecycle l SET media_declared_pages=(SELECT count(*) FROM training_dataset_external_media_pages p
        WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)
            =(l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version) AND p.declaration IS NOT NULL),
    media_last_declared_member=(SELECT p.declaration->'members'->-1->>'memberId'
        FROM training_dataset_external_media_pages p
        WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)
            =(l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version) AND p.declaration IS NOT NULL
        ORDER BY p.ordinal DESC LIMIT 1)
WHERE l.external_media_intake_required;
ALTER TABLE training_dataset_lifecycle ADD CONSTRAINT dataset_media_declared_page_progress
    CHECK ((media_declared_pages=0 AND media_last_declared_member IS NULL)
        OR (media_declared_pages>0 AND external_media_intake_required AND media_last_declared_member IS NOT NULL));

CREATE FUNCTION require_dataset_declaration_page_membership(page training_dataset_external_media_pages,
        header jsonb) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    total integer := (header->>'memberCount')::integer;
    pages integer := (total+7)/8;
    width integer := 1;
    depth integer := 0;
    step integer;
    sibling bytea;
    current_hash bytea;
    empty_hash bytea := sha256(decode('02','hex'));
BEGIN
    WHILE width<pages LOOP width:=width*2; depth:=depth+1; END LOOP;
    IF total IS NULL OR total<1 OR total>100000000 OR page.ordinal>=pages
        OR page.declaration_wire IS NULL OR page.declared_siblings IS NULL
        OR cardinality(page.declared_siblings)<>depth
        OR COALESCE(array_lower(page.declared_siblings,1),1)<>1
        OR jsonb_array_length(page.declaration->'members')<>LEAST(8,total-page.ordinal*8)
        OR header->>'rootSha256' IS NULL OR header->>'rootSha256' !~ '^[a-f0-9]{64}$' THEN
        RAISE EXCEPTION 'Dataset declaration page differs from its immutable shape';
    END IF;
    current_hash:=sha256(decode('00','hex')||int4send(page.ordinal)
        ||int4send(jsonb_array_length(page.declaration->'members'))||sha256(convert_to(page.declaration_wire,'UTF8')));
    IF encode(current_hash,'hex') IS DISTINCT FROM page.declaration_leaf_sha256 THEN
        RAISE EXCEPTION 'Dataset declaration leaf differs from its canonical bytes';
    END IF;
    FOR step IN 0..depth-1 LOOP
        IF page.declared_siblings[step+1] IS NULL OR page.declared_siblings[step+1] !~ '^[a-f0-9]{64}$' THEN
            RAISE EXCEPTION 'Invalid declaration membership digest';
        END IF;
        sibling:=decode(page.declared_siblings[step+1],'hex');
        IF ((((page.ordinal>>step)#1)<<step)>=pages) AND sibling<>empty_hash THEN
            RAISE EXCEPTION 'Dataset declaration commitment has noncanonical padding';
        END IF;
        IF ((page.ordinal>>step)&1)=0 THEN
            current_hash:=sha256(decode('01','hex')||current_hash||sibling);
        ELSE
            current_hash:=sha256(decode('01','hex')||sibling||current_hash);
        END IF;
        empty_hash:=sha256(decode('01','hex')||empty_hash||empty_hash);
    END LOOP;
    IF encode(current_hash,'hex') IS DISTINCT FROM header->>'rootSha256' THEN
        RAISE EXCEPTION 'Dataset declaration page does not belong to its immutable root';
    END IF;
END $$;

CREATE OR REPLACE FUNCTION guard_dataset_media_intake_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.external_media_intake_required AND NOT NEW.external_media_intake_required THEN
        RAISE EXCEPTION 'Original Dataset media intake cannot be removed';
    END IF;
    IF NOT OLD.external_media_intake_required AND NEW.external_media_intake_required
        AND (OLD.state<>'DEFINED' OR OLD.pin_state<>'ABSENT' OR NOT EXISTS (
            SELECT 1 FROM training_dataset_versions v
            WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
                =(OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version)
                AND (jsonb_typeof(v.definition_json#>'{external_media,members}')='array'
                    OR (v.definition_json#>>'{external_media,format}'='dataset-media-declarations-v2'
                        AND (v.definition_json#>>'{external_media,memberCount}')::integer BETWEEN 1 AND 100000000
                        AND v.definition_json#>>'{external_media,rootSha256}' ~ '^[a-f0-9]{64}$'))
        )) THEN RAISE EXCEPTION 'Media intake requires its original immutable Dataset definition'; END IF;
    RETURN NEW;
END $$;
CREATE OR REPLACE FUNCTION guard_dataset_external_media_page() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    original_definition jsonb;
    declared_page jsonb;
    managed_page jsonb;
    intake_required boolean;
    next_ordinal integer;
    prior_member text;
BEGIN
    IF TG_OP NOT IN ('INSERT','UPDATE') THEN
        RAISE EXCEPTION 'Dataset external media page is immutable';
    END IF;
    IF TG_OP='UPDATE' AND (OLD.members IS NOT NULL OR OLD.declaration IS NULL OR NEW.members IS NULL
        OR (to_jsonb(OLD)-'members'-'page_sha256') IS DISTINCT FROM (to_jsonb(NEW)-'members'-'page_sha256')) THEN
        RAISE EXCEPTION 'Dataset external media page is immutable';
    END IF;
    SELECT l.external_media_intake_required,l.media_declared_pages,l.media_last_declared_member
        INTO STRICT intake_required,next_ordinal,prior_member
        FROM training_dataset_lifecycle l
        WHERE (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
        FOR UPDATE;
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
        IF NEW.ordinal<>next_ordinal OR EXISTS (
            SELECT 1 FROM (
                SELECT member->>'memberId' AS member_id,
                    lag(member->>'memberId',1,prior_member) OVER (ORDER BY position) AS previous
                FROM jsonb_array_elements(NEW.declaration->'members') WITH ORDINALITY AS entry(member,position)
            ) ordered WHERE member_id IS NULL OR member_id=''
                OR previous COLLATE "C">=member_id COLLATE "C") THEN
            RAISE EXCEPTION 'Dataset declaration pages require globally ordered unique member identities';
        END IF;
        IF original_definition->>'format'='dataset-media-declarations-v2' THEN
            PERFORM require_dataset_declaration_page_membership(NEW,original_definition);
            RETURN NEW;
        END IF;
        IF NEW.declaration_wire IS NOT NULL THEN
            RAISE EXCEPTION 'Historical inline declaration cannot change format';
        END IF;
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

CREATE FUNCTION advance_dataset_media_declaration_progress() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE training_dataset_lifecycle SET media_declared_pages=media_declared_pages+1,
        media_last_declared_member=NEW.declaration->'members'->-1->>'memberId'
    WHERE (tenant_id,catalog_name,schema_name,dataset_name,version)
        =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
        AND external_media_intake_required AND media_declared_pages=NEW.ordinal;
    IF NOT FOUND THEN RAISE EXCEPTION 'Dataset declaration progress no longer belongs to this page'; END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER advance_dataset_media_declaration_progress
    AFTER INSERT ON training_dataset_external_media_pages
    FOR EACH ROW WHEN (NEW.members IS NULL AND NEW.declaration IS NOT NULL)
    EXECUTE FUNCTION advance_dataset_media_declaration_progress();

CREATE FUNCTION guard_dataset_media_declaration_progress() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.media_declared_pages,NEW.media_last_declared_member) IS DISTINCT FROM
        (OLD.media_declared_pages,OLD.media_last_declared_member)
        AND (pg_trigger_depth()<>2 OR NEW.media_declared_pages<>OLD.media_declared_pages+1
            OR NOT EXISTS(SELECT 1 FROM training_dataset_external_media_pages p
                WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version,p.ordinal)
                    =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,OLD.media_declared_pages)
                    AND p.declaration->'members'->-1->>'memberId'=NEW.media_last_declared_member)) THEN
        RAISE EXCEPTION 'Dataset declaration progress is only advanced by its original immutable page';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_dataset_media_declaration_progress
    BEFORE UPDATE OF media_declared_pages,media_last_declared_member ON training_dataset_lifecycle
    FOR EACH ROW EXECUTE FUNCTION guard_dataset_media_declaration_progress();

CREATE FUNCTION require_complete_paged_dataset_declaration() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.state='DEFINED' AND NEW.state='PUBLISHING' AND EXISTS (
        SELECT 1 FROM training_dataset_versions v
        WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
            AND v.definition_json#>>'{external_media,format}'='dataset-media-declarations-v2'
            AND (NOT NEW.external_media_intake_required OR NEW.media_declared_pages<>
                ((v.definition_json#>>'{external_media,memberCount}')::integer+7)/8)) THEN
        RAISE EXCEPTION 'Dataset publication requires the complete original paged declaration';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER require_complete_paged_dataset_declaration
    BEFORE UPDATE OF state ON training_dataset_lifecycle
    FOR EACH ROW EXECUTE FUNCTION require_complete_paged_dataset_declaration();
