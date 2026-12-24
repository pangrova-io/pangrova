-- Independent proof pages retain the existing original Dataset owner. A
-- compact immutable commitment tree supports bounded publication and random reopen.
ALTER TABLE training_dataset_lifecycle ADD COLUMN media_proved_pages INTEGER NOT NULL DEFAULT 0
    CHECK(media_proved_pages BETWEEN 0 AND media_declared_pages);
CREATE TABLE training_dataset_external_media_proof_nodes (
    tenant_id VARCHAR(255) NOT NULL,
    catalog_name VARCHAR(255) NOT NULL,
    schema_name VARCHAR(255) NOT NULL,
    dataset_name VARCHAR(255) NOT NULL,
    version BIGINT NOT NULL,
    level INTEGER NOT NULL CHECK(level BETWEEN 0 AND 24),
    ordinal INTEGER NOT NULL CHECK(ordinal BETWEEN 0 AND 12500000),
    node_sha256 VARCHAR(64) NOT NULL CHECK(node_sha256 ~ '^[a-f0-9]{64}$'),
    PRIMARY KEY (tenant_id,catalog_name,schema_name,dataset_name,version,level,ordinal),
    FOREIGN KEY (tenant_id,catalog_name,schema_name,dataset_name,version)
        REFERENCES training_dataset_lifecycle(tenant_id,catalog_name,schema_name,dataset_name,version)
);
CREATE INDEX dataset_declaration_member_id_lookup ON training_dataset_external_media_pages
    USING gin ((declaration->'members') jsonb_path_ops) WHERE declaration_wire IS NOT NULL;
ALTER TABLE training_dataset_external_media_roots
    ADD COLUMN page_merkle_sha256 VARCHAR(64) CHECK(page_merkle_sha256 ~ '^[a-f0-9]{64}$'),
    ALTER COLUMN page_sha256s DROP NOT NULL,
    DROP CONSTRAINT dataset_media_root_page_commitments,
    DROP CONSTRAINT dataset_external_media_paged_root,
    ADD CONSTRAINT dataset_media_root_page_commitments CHECK (
        (page_merkle_sha256 IS NULL AND page_sha256s IS NOT NULL AND array_lower(page_sha256s,1)=1
           AND array_position(page_sha256s,NULL) IS NULL
           AND cardinality(page_sha256s)=((proof_metadata->>'memberCount')::integer+7)/8)
        OR (page_merkle_sha256 IS NOT NULL AND page_sha256s IS NULL)),
    ADD CONSTRAINT dataset_external_media_paged_root CHECK (
        proof_metadata ? 'memberCount' AND jsonb_typeof(proof_metadata->'memberCount')='number'
        AND (proof_metadata->>'memberCount')::integer BETWEEN 1
            AND CASE WHEN page_merkle_sha256 IS NULL THEN 256 ELSE 100000000 END
        AND NOT(proof_metadata ? 'members'));

CREATE FUNCTION dataset_media_proof_depth(pages integer) RETURNS integer LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    width integer:=1;
    depth integer:=0;
BEGIN
    WHILE width<pages LOOP width:=width*2; depth:=depth+1; END LOOP;
    RETURN depth;
END $$;
CREATE FUNCTION dataset_media_proof_frame(value text) RETURNS bytea LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT int4send(octet_length(value))||convert_to(value,'UTF8')
$$;

CREATE FUNCTION guard_dataset_media_proof_node() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP<>'INSERT' OR pg_trigger_depth()<>2 THEN
        RAISE EXCEPTION 'Dataset proof tree nodes are immutable derived commitments';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_dataset_media_proof_node
    BEFORE INSERT OR UPDATE OR DELETE ON training_dataset_external_media_proof_nodes
    FOR EACH ROW EXECUTE FUNCTION guard_dataset_media_proof_node();
CREATE TRIGGER guard_dataset_media_proof_nodes_truncate
    BEFORE TRUNCATE ON training_dataset_external_media_proof_nodes
    FOR EACH STATEMENT EXECUTE FUNCTION guard_dataset_media_proof_node();

CREATE OR REPLACE FUNCTION guard_dataset_external_media_page() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    original_definition jsonb;
    declared_page jsonb;
    managed_page jsonb;
    intake_required boolean;
    next_ordinal integer;
    prior_member text;
    next_proof integer;
    original_state text;
    original_pin_state text;
    original_horizon timestamptz;
BEGIN
    IF TG_OP NOT IN ('INSERT','UPDATE') THEN
        RAISE EXCEPTION 'Dataset external media page is immutable';
    END IF;
    IF TG_OP='UPDATE' AND (OLD.members IS NOT NULL OR OLD.declaration IS NULL OR NEW.members IS NULL
        OR (to_jsonb(OLD)-'members'-'page_sha256') IS DISTINCT FROM (to_jsonb(NEW)-'members'-'page_sha256')) THEN
        RAISE EXCEPTION 'Dataset external media page is immutable';
    END IF;
    SELECT l.external_media_intake_required,l.media_declared_pages,l.media_last_declared_member,
            l.media_proved_pages,l.state,l.pin_state,l.retention_until
        INTO STRICT intake_required,next_ordinal,prior_member,next_proof,original_state,original_pin_state,original_horizon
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
    SELECT v.definition_json->'external_media' INTO STRICT original_definition
        FROM training_dataset_versions v
        WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    IF original_definition->>'format'='dataset-media-declarations-v2' THEN
        IF NOT intake_required OR TG_OP<>'UPDATE' OR NEW.declaration_wire IS NULL
            OR NEW.ordinal<>next_proof OR next_proof>=next_ordinal
            OR original_state<>'PUBLISHING' OR original_pin_state<>'PINNED'
            OR jsonb_array_length(NEW.members)<>jsonb_array_length(NEW.declaration->'members')
            OR EXISTS (SELECT 1 FROM jsonb_array_elements(NEW.declaration->'members')
                    WITH ORDINALITY AS declared(member,position)
                JOIN jsonb_array_elements(NEW.members) WITH ORDINALITY AS verified(member,position)
                    USING(position)
                WHERE declared.member-'profileName' IS DISTINCT FROM verified.member-'retainedUntil'
                    OR verified.member->>'retainedUntil' IS NULL
                    OR (verified.member->>'retainedUntil')::timestamptz<original_horizon) THEN
            RAISE EXCEPTION 'Verified media page differs from its original immutable declared owner or retention';
        END IF;
        IF EXISTS(SELECT 1 FROM jsonb_array_elements(NEW.members) entry(member)
            GROUP BY member->'object' HAVING count(DISTINCT member->>'objectSha256')>1)
            OR EXISTS(SELECT 1 FROM jsonb_array_elements(NEW.members) incoming(member)
            JOIN training_dataset_external_media_pages p ON p.tenant_id=NEW.tenant_id
                AND p.catalog_name=NEW.catalog_name AND p.schema_name=NEW.schema_name
                AND p.dataset_name=NEW.dataset_name AND p.version=NEW.version
                AND p.members @> jsonb_build_array(jsonb_build_object('object',incoming.member->'object'))
            CROSS JOIN LATERAL jsonb_array_elements(p.members) retained(member)
            WHERE retained.member->'object'=incoming.member->'object'
                AND retained.member->>'objectSha256' IS DISTINCT FROM incoming.member->>'objectSha256') THEN
            RAISE EXCEPTION 'Shared media revision has conflicting original byte identity';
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


CREATE FUNCTION advance_dataset_media_proof_tree() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    total_pages integer;
    max_level integer;
    current_level integer:=0;
    position integer:=NEW.ordinal;
    current_hash bytea:=sha256(decode('03','hex')||int4send(NEW.ordinal)||decode(NEW.page_sha256,'hex'));
    sibling bytea;
    empty_hash bytea:=sha256(decode('05','hex'));
BEGIN
    SELECT media_declared_pages INTO STRICT total_pages FROM training_dataset_lifecycle l
        WHERE (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    max_level:=dataset_media_proof_depth(total_pages);
    LOOP
        INSERT INTO training_dataset_external_media_proof_nodes
            (tenant_id,catalog_name,schema_name,dataset_name,version,level,ordinal,node_sha256)
        VALUES(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,
            current_level,position,encode(current_hash,'hex'));
        EXIT WHEN current_level=max_level;
        IF position%2=1 THEN
            SELECT decode(n.node_sha256,'hex') INTO STRICT sibling FROM training_dataset_external_media_proof_nodes n
            WHERE (n.tenant_id,n.catalog_name,n.schema_name,n.dataset_name,n.version,n.level,n.ordinal)
                =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,current_level,position-1);
            current_hash:=sha256(decode('04','hex')||sibling||current_hash);
        ELSIF NEW.ordinal=total_pages-1 AND ((position+1)<<current_level)>=total_pages THEN
            current_hash:=sha256(decode('04','hex')||current_hash||empty_hash);
        ELSE
            EXIT;
        END IF;
        position:=position/2;
        current_level:=current_level+1;
        empty_hash:=sha256(decode('04','hex')||empty_hash||empty_hash);
    END LOOP;
    UPDATE training_dataset_lifecycle SET media_proved_pages=media_proved_pages+1
    WHERE (tenant_id,catalog_name,schema_name,dataset_name,version)
        =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
        AND media_proved_pages=NEW.ordinal;
    IF NOT FOUND THEN RAISE EXCEPTION 'Verified media progress no longer belongs to its original page'; END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER advance_dataset_media_proof_tree
    AFTER UPDATE OF members ON training_dataset_external_media_pages FOR EACH ROW
    WHEN (OLD.members IS NULL AND NEW.members IS NOT NULL AND NEW.declaration_wire IS NOT NULL)
    EXECUTE FUNCTION advance_dataset_media_proof_tree();

CREATE FUNCTION guard_dataset_media_proof_progress() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.media_proved_pages<>OLD.media_proved_pages
        AND (pg_trigger_depth()<>2 OR NEW.media_proved_pages<>OLD.media_proved_pages+1
            OR NOT EXISTS(SELECT 1 FROM training_dataset_external_media_pages p
                WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version,p.ordinal)
                    =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,OLD.media_proved_pages)
                    AND p.declaration_wire IS NOT NULL AND p.members IS NOT NULL)) THEN
        RAISE EXCEPTION 'Verified media progress is only advanced by its original proof page';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_dataset_media_proof_progress
    BEFORE UPDATE OF media_proved_pages ON training_dataset_lifecycle
    FOR EACH ROW EXECUTE FUNCTION guard_dataset_media_proof_progress();

CREATE OR REPLACE FUNCTION guard_dataset_external_media_root() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'INSERT' THEN
        RAISE EXCEPTION 'Dataset external media root is immutable';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM training_dataset_lifecycle l
        JOIN training_dataset_versions v USING (tenant_id, catalog_name, schema_name, dataset_name, version)
        WHERE (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
            = (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
          AND l.state = 'PUBLISHING' AND l.pin_state = 'PINNED' AND l.read_strategy = 'SNAPSHOT'
          AND v.definition_sha256 = NEW.definition_sha256 AND v.definition_json ? 'external_media') THEN
        RAISE EXCEPTION 'External media root must belong to its original retained Dataset publication';
    END IF;
    IF NEW.page_merkle_sha256 IS NOT NULL THEN
        IF NOT EXISTS (SELECT 1 FROM training_dataset_lifecycle l JOIN training_dataset_versions v
                USING (tenant_id,catalog_name,schema_name,dataset_name,version)
            WHERE (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
                =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
                AND v.definition_json#>>'{external_media,format}'='dataset-media-declarations-v2'
                AND (v.definition_json#>>'{external_media,memberCount}')::integer
                    =(NEW.proof_metadata->>'memberCount')::integer
                AND NEW.proof_metadata->>'definitionSha256'=NEW.definition_sha256
                AND (NEW.proof_metadata->>'retainThrough')::timestamptz=l.retention_until
                AND l.media_declared_pages=l.media_proved_pages
                AND l.media_proved_pages=((NEW.proof_metadata->>'memberCount')::integer+7)/8
                AND EXISTS (SELECT 1 FROM training_dataset_external_media_proof_nodes n
                    WHERE (n.tenant_id,n.catalog_name,n.schema_name,n.dataset_name,n.version)
                        =(l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
                        AND n.level=dataset_media_proof_depth(l.media_proved_pages) AND n.ordinal=0
                        AND n.node_sha256=NEW.page_merkle_sha256)
                AND NEW.root_sha256=encode(sha256(decode('06','hex')
                    ||dataset_media_proof_frame(NEW.definition_sha256)
                    ||dataset_media_proof_frame(NEW.proof_metadata->>'retainThrough')
                    ||dataset_media_proof_frame(NEW.proof_metadata->>'memberCount')
                    ||dataset_media_proof_frame(NEW.page_merkle_sha256)),'hex')) THEN
            RAISE EXCEPTION 'Paged Dataset root lacks its complete original verified page tree';
        END IF;
    ELSIF EXISTS (SELECT 1 FROM training_dataset_versions v WHERE
            (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
                =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
            AND v.definition_json#>>'{external_media,format}'='dataset-media-declarations-v2') THEN
        RAISE EXCEPTION 'Paged Dataset cannot fall back to the historical inline proof root';
    END IF;
    RETURN NEW;
END;
$$;


CREATE OR REPLACE FUNCTION require_published_dataset_external_media_root() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state='PUBLISHED' AND EXISTS (SELECT 1 FROM training_dataset_versions v
        WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
        AND v.definition_json ? 'external_media'
        AND NOT EXISTS (SELECT 1 FROM training_dataset_external_media_roots r
            WHERE (r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version)
                =(v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
                AND r.definition_sha256=v.definition_sha256
                AND ((r.page_merkle_sha256 IS NOT NULL
                    AND v.definition_json#>>'{external_media,format}'='dataset-media-declarations-v2'
                    AND (r.proof_metadata->>'memberCount')::integer=(v.definition_json#>>'{external_media,memberCount}')::integer
                    AND NEW.media_declared_pages=NEW.media_proved_pages
                    AND NEW.media_proved_pages=((r.proof_metadata->>'memberCount')::integer+7)/8)
                OR (r.page_merkle_sha256 IS NULL
                    AND (r.proof_metadata->>'memberCount')::integer=jsonb_array_length(v.definition_json->'external_media'->'members')
                    AND (SELECT count(*) FROM training_dataset_external_media_pages p
                        WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)
                            =(r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version)
                            AND p.members IS NOT NULL AND p.page_sha256 IS NOT NULL)
                        =((r.proof_metadata->>'memberCount')::integer+7)/8)))) THEN
        RAISE EXCEPTION 'Published Dataset lacks its exact external media proof pages';
    END IF;
    RETURN NEW;
END $$;
