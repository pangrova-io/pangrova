-- Exact retained-slice metadata projection under the original Dataset lifecycle owner.
ALTER TABLE training_dataset_lifecycle
    ADD COLUMN media_quality_proved_pages integer NOT NULL DEFAULT 0,
    ADD COLUMN media_quality_slice_chain_sha256 varchar(64),
    ADD COLUMN media_quality_train_count integer NOT NULL DEFAULT 0,
    ADD COLUMN media_quality_validation_count integer NOT NULL DEFAULT 0,
    ADD COLUMN media_quality_test_count integer NOT NULL DEFAULT 0,
    ADD CONSTRAINT chk_dataset_paged_quality_proof_progress CHECK (
        media_quality_proved_pages BETWEEN 0 AND media_proved_pages
        AND media_quality_train_count>=0 AND media_quality_validation_count>=0 AND media_quality_test_count>=0
        AND media_quality_train_count+media_quality_validation_count+media_quality_test_count<=100000000
        AND ((media_quality_proved_pages=0 AND media_quality_slice_chain_sha256 IS NULL
                AND media_quality_train_count+media_quality_validation_count+media_quality_test_count=0)
            OR (media_quality_proved_pages>0 AND media_quality_slice_chain_sha256 IS NOT NULL
                AND media_quality_slice_chain_sha256 ~ '^[a-f0-9]{64}$')));

ALTER TABLE training_dataset_external_media_pages
    ADD COLUMN quality_slice_page_sha256 varchar(64),
    ADD COLUMN quality_slice_chain_sha256 varchar(64),
    ADD CONSTRAINT chk_dataset_paged_quality_slice_receipt CHECK (
        (quality_slice_page_sha256 IS NULL AND quality_slice_chain_sha256 IS NULL)
        OR (members IS NOT NULL AND quality_wire IS NOT NULL AND quality_slice_page_sha256 IS NOT NULL
            AND quality_slice_chain_sha256 IS NOT NULL AND quality_slice_page_sha256 ~ '^[a-f0-9]{64}$'
            AND quality_slice_chain_sha256 ~ '^[a-f0-9]{64}$'));

CREATE TABLE training_dataset_paged_quality_members (
    tenant_id varchar(255) NOT NULL,catalog_name varchar(255) NOT NULL,schema_name varchar(255) NOT NULL,
    dataset_name varchar(255) NOT NULL,version bigint NOT NULL,ordinal integer NOT NULL,
    member_id text NOT NULL CHECK(octet_length(member_id) BETWEEN 1 AND 128),
    group_id text NOT NULL CHECK(octet_length(group_id) BETWEEN 1 AND 128),
    split varchar(16) NOT NULL CHECK(split IN ('TRAIN','VALIDATION','TEST')),
    object_sha256 varchar(64) NOT NULL CHECK(object_sha256 ~ '^[a-f0-9]{64}$'),
    slice_start bigint NOT NULL CHECK(slice_start>=0),slice_end bigint NOT NULL CHECK(slice_end>slice_start),
    slice_sha256 varchar(64) NOT NULL CHECK(slice_sha256 ~ '^[a-f0-9]{64}$'),
    PRIMARY KEY(tenant_id,catalog_name,schema_name,dataset_name,version,member_id),
    UNIQUE(tenant_id,catalog_name,schema_name,dataset_name,version,slice_sha256),
    UNIQUE(tenant_id,catalog_name,schema_name,dataset_name,version,object_sha256,slice_start,slice_end),
    FOREIGN KEY(tenant_id,catalog_name,schema_name,dataset_name,version,ordinal)
        REFERENCES training_dataset_external_media_pages(tenant_id,catalog_name,schema_name,dataset_name,version,ordinal));
CREATE INDEX idx_dataset_paged_quality_group
    ON training_dataset_paged_quality_members(tenant_id,catalog_name,schema_name,dataset_name,version,group_id,split);
CREATE INDEX idx_dataset_paged_quality_page
    ON training_dataset_paged_quality_members(tenant_id,catalog_name,schema_name,dataset_name,version,ordinal);
CREATE INDEX idx_dataset_paged_quality_interval
    ON training_dataset_paged_quality_members(tenant_id,catalog_name,schema_name,dataset_name,version,
        object_sha256,slice_start,member_id COLLATE "C");

CREATE FUNCTION guard_original_paged_quality_member() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP<>'INSERT' THEN RAISE EXCEPTION 'Verified original quality member is immutable'; END IF;
    IF NOT EXISTS(SELECT 1 FROM training_dataset_lifecycle l
        JOIN pangrova_authorization_revision a ON a.singleton
        JOIN training_dataset_external_media_pages p
            USING(tenant_id,catalog_name,schema_name,dataset_name,version)
        CROSS JOIN LATERAL jsonb_array_elements(p.quality_wire::jsonb->'assignments') q(assignment)
        CROSS JOIN LATERAL jsonb_array_elements(p.members) m(member)
        WHERE (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
            AND l.state='PUBLISHING' AND l.pin_state='PINNED'
            AND l.media_quality_proved_pages=NEW.ordinal AND l.media_authority_checked_pages>NEW.ordinal
            AND l.media_authority_revision=a.revision
            AND current_setting('pangrova.paged_quality_digest_owner',TRUE)=concat(l.media_authority_generation,':',NEW.ordinal)
            AND p.ordinal=NEW.ordinal AND p.quality_slice_page_sha256 IS NULL
            AND (p.authorization_revision,p.authorization_subject_sha256,p.authorization_generation)
                =(l.media_authority_revision,l.media_authority_subject_sha256,l.media_authority_generation)
            AND m.member->>'memberId'=NEW.member_id AND q.assignment->>'memberId'=NEW.member_id
            AND q.assignment->>'groupId'=NEW.group_id AND q.assignment->>'split'=NEW.split
            AND m.member->>'objectSha256'=NEW.object_sha256
            AND (m.member->>'offset')::bigint=NEW.slice_start
            AND (m.member->>'offset')::bigint+(m.member->>'length')::bigint=NEW.slice_end
            AND (NEW.slice_start<>0 OR NEW.slice_end<>(m.member#>>'{object,sizeBytes}')::bigint
                OR NEW.slice_sha256=NEW.object_sha256)
        FOR UPDATE OF l) THEN
        RAISE EXCEPTION 'Verified quality member differs from its authorized original exact page';
    END IF;
    IF EXISTS(SELECT 1 FROM training_dataset_paged_quality_members p
        WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
            AND p.slice_sha256=NEW.slice_sha256) THEN
        RAISE EXCEPTION 'Frozen media quality blocked publication: DUPLICATE_SLICE_CONTENT';
    END IF;
    IF EXISTS(SELECT 1 FROM training_dataset_paged_quality_members p
        WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
            AND (p.object_sha256,p.slice_start,p.slice_end)=(NEW.object_sha256,NEW.slice_start,NEW.slice_end)) THEN
        RAISE EXCEPTION 'Frozen media quality blocked publication: DUPLICATE_INTERVAL';
    END IF;
    IF EXISTS(SELECT 1 FROM training_dataset_paged_quality_members p
        WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
            AND p.group_id=NEW.group_id AND p.split<>NEW.split) THEN
        RAISE EXCEPTION 'Frozen media quality blocked publication: CROSS_SPLIT_GROUP';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_original_paged_quality_member BEFORE INSERT OR UPDATE OR DELETE
    ON training_dataset_paged_quality_members FOR EACH ROW EXECUTE FUNCTION guard_original_paged_quality_member();
CREATE TRIGGER guard_original_paged_quality_member_truncate BEFORE TRUNCATE
    ON training_dataset_paged_quality_members FOR EACH STATEMENT EXECUTE FUNCTION guard_original_paged_quality_member();

CREATE FUNCTION require_original_paged_quality_slice_receipt(page training_dataset_external_media_pages)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE member_count integer; roster bytea; page_hash bytea; old_chain bytea; authority_generation bigint;
BEGIN
    SELECT decode(COALESCE(l.media_quality_slice_chain_sha256,encode(sha256(decode('0c','hex')),'hex')),'hex'),
        l.media_authority_generation INTO old_chain,authority_generation
        FROM training_dataset_lifecycle l JOIN pangrova_authorization_revision a ON a.singleton
        WHERE (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
            =(page.tenant_id,page.catalog_name,page.schema_name,page.dataset_name,page.version)
            AND l.state='PUBLISHING' AND l.pin_state='PINNED' AND l.media_quality_proved_pages=page.ordinal
            AND l.media_authority_checked_pages>page.ordinal AND l.media_authority_revision=a.revision
            AND (page.authorization_revision,page.authorization_subject_sha256,page.authorization_generation)
                =(l.media_authority_revision,l.media_authority_subject_sha256,l.media_authority_generation)
        FOR UPDATE OF l;
    IF NOT FOUND OR current_setting('pangrova.paged_quality_digest_owner',TRUE)
            IS DISTINCT FROM concat(authority_generation,':',page.ordinal) THEN
        RAISE EXCEPTION 'Exact quality receipt lacks its current original owner';
    END IF;
    SELECT count(*)::integer,string_agg(dataset_media_proof_frame(p.member_id)
        ||dataset_media_proof_frame(p.slice_sha256),''::bytea ORDER BY p.member_id COLLATE "C")
        INTO member_count,roster FROM training_dataset_paged_quality_members p
        WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version,p.ordinal)
            =(page.tenant_id,page.catalog_name,page.schema_name,page.dataset_name,page.version,page.ordinal);
    IF member_count<>jsonb_array_length(page.members) OR roster IS NULL THEN
        RAISE EXCEPTION 'Exact quality proof page lacks complete original member coverage';
    END IF;
    page_hash:=sha256(decode('0a','hex')||int4send(page.ordinal)||int4send(member_count)
        ||decode(page.page_sha256,'hex')||decode(page.quality_leaf_sha256,'hex')||roster);
    IF page.quality_slice_page_sha256 IS DISTINCT FROM encode(page_hash,'hex')
        OR page.quality_slice_chain_sha256 IS DISTINCT FROM encode(sha256(decode('0b','hex')||old_chain||page_hash),'hex') THEN
        RAISE EXCEPTION 'Exact quality slice page or original ordered chain differs from its verified members';
    END IF;
END $$;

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
    IF TG_OP='INSERT' AND (NEW.quality_slice_page_sha256 IS NOT NULL OR NEW.quality_slice_chain_sha256 IS NOT NULL) THEN
        RAISE EXCEPTION 'Original media page cannot manufacture verified quality evidence';
    END IF;
    IF TG_OP='UPDATE' AND OLD.members IS NOT NULL AND NEW.members IS NOT NULL
        AND OLD.quality_wire IS NOT NULL AND OLD.quality_slice_page_sha256 IS NULL
        AND NEW.quality_slice_page_sha256 IS NOT NULL AND NEW.quality_slice_chain_sha256 IS NOT NULL
        AND (to_jsonb(OLD)-'quality_slice_page_sha256'-'quality_slice_chain_sha256')
            IS NOT DISTINCT FROM (to_jsonb(NEW)-'quality_slice_page_sha256'-'quality_slice_chain_sha256') THEN
        PERFORM require_original_paged_quality_slice_receipt(NEW);
        RETURN NEW;
    END IF;
    IF TG_OP='INSERT' AND (NEW.authorization_revision IS NOT NULL
            OR NEW.authorization_subject_sha256 IS NOT NULL OR NEW.authorization_generation IS NOT NULL) THEN
        RAISE EXCEPTION 'New media page cannot manufacture a Stage authorization receipt';
    END IF;
    IF TG_OP='UPDATE' AND OLD.members IS NOT NULL AND NEW.members IS NOT NULL
        AND OLD.declaration_wire IS NOT NULL
        AND (NEW.authorization_revision,NEW.authorization_subject_sha256,NEW.authorization_generation)
            IS DISTINCT FROM (OLD.authorization_revision,OLD.authorization_subject_sha256,OLD.authorization_generation)
        AND (to_jsonb(OLD)-'authorization_revision'-'authorization_subject_sha256'-'authorization_generation')
            IS NOT DISTINCT FROM
                (to_jsonb(NEW)-'authorization_revision'-'authorization_subject_sha256'-'authorization_generation') THEN
        IF NEW.authorization_revision IS NULL OR NEW.authorization_subject_sha256 IS NULL
            OR NEW.authorization_generation IS NULL OR NOT EXISTS(
                SELECT 1 FROM training_dataset_lifecycle l
                JOIN pangrova_authorization_revision a ON a.singleton
                WHERE (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
                    =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
                AND l.state='PUBLISHING' AND l.pin_state='PINNED' AND l.external_media_intake_required
                AND NEW.ordinal=l.media_authority_checked_pages
                AND NEW.authorization_revision=l.media_authority_revision AND a.revision=l.media_authority_revision
                AND NEW.authorization_subject_sha256=l.media_authority_subject_sha256
                AND NEW.authorization_generation=l.media_authority_generation
                AND current_setting('pangrova.paged_media_authority_ack',TRUE)
                    =concat(NEW.authorization_revision,':',NEW.authorization_subject_sha256,':',
                        NEW.authorization_generation,':',NEW.ordinal)
                FOR UPDATE OF l) THEN
            RAISE EXCEPTION 'Stage authorization receipt differs from its current original owner';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP='DELETE' THEN
        PERFORM 1 FROM training_dataset_lifecycle l
            WHERE (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
                =(OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version)
            FOR UPDATE;
        IF OLD.declaration IS NOT NULL AND OLD.members IS NULL AND OLD.page_sha256 IS NULL
            AND dataset_media_unproved_intake_retired(OLD.tenant_id,OLD.catalog_name,OLD.schema_name,
                OLD.dataset_name,OLD.version)
            AND NOT EXISTS(SELECT 1 FROM training_dataset_external_media_proof_nodes n
                WHERE (n.tenant_id,n.catalog_name,n.schema_name,n.dataset_name,n.version,n.ordinal)
                    =(OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version,OLD.ordinal)
                    AND n.level=0) THEN
            RETURN OLD;
        END IF;
        RAISE EXCEPTION 'Dataset external media page is immutable';
    END IF;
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

CREATE FUNCTION guard_original_paged_quality_progress() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE train integer; validation integer; test integer; chain text;
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.media_quality_proved_pages<>0 OR NEW.media_quality_slice_chain_sha256 IS NOT NULL
            OR NEW.media_quality_train_count<>0 OR NEW.media_quality_validation_count<>0
            OR NEW.media_quality_test_count<>0 THEN
            RAISE EXCEPTION 'Original quality progress cannot be manufactured';
        END IF;
        RETURN NEW;
    END IF;
    IF (NEW.media_quality_proved_pages,NEW.media_quality_slice_chain_sha256,NEW.media_quality_train_count,
            NEW.media_quality_validation_count,NEW.media_quality_test_count)
        IS NOT DISTINCT FROM (OLD.media_quality_proved_pages,OLD.media_quality_slice_chain_sha256,
            OLD.media_quality_train_count,OLD.media_quality_validation_count,OLD.media_quality_test_count) THEN
        RETURN NEW;
    END IF;
    IF pg_trigger_depth()<>2 OR NEW.media_quality_proved_pages<>OLD.media_quality_proved_pages+1
        OR NEW.state<>'PUBLISHING' THEN RAISE EXCEPTION 'Quality progress only advances from original receipt'; END IF;
    SELECT p.quality_slice_chain_sha256 INTO chain FROM training_dataset_external_media_pages p
        WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version,p.ordinal)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,OLD.media_quality_proved_pages);
    SELECT count(*) FILTER (WHERE split='TRAIN')::integer,count(*) FILTER (WHERE split='VALIDATION')::integer,
        count(*) FILTER (WHERE split='TEST')::integer INTO train,validation,test
        FROM training_dataset_paged_quality_members p
        WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version,p.ordinal)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,OLD.media_quality_proved_pages);
    IF chain IS NULL OR chain IS DISTINCT FROM NEW.media_quality_slice_chain_sha256
        OR NEW.media_quality_train_count<>OLD.media_quality_train_count+train
        OR NEW.media_quality_validation_count<>OLD.media_quality_validation_count+validation
        OR NEW.media_quality_test_count<>OLD.media_quality_test_count+test THEN
        RAISE EXCEPTION 'Quality progress differs from exact original receipt';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_original_paged_quality_progress
    BEFORE INSERT OR UPDATE OF media_quality_proved_pages,media_quality_slice_chain_sha256,
        media_quality_train_count,media_quality_validation_count,media_quality_test_count
    ON training_dataset_lifecycle FOR EACH ROW EXECUTE FUNCTION guard_original_paged_quality_progress();

CREATE FUNCTION advance_original_paged_quality_progress() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE train integer; validation integer; test integer;
BEGIN
    SELECT count(*) FILTER (WHERE split='TRAIN')::integer,count(*) FILTER (WHERE split='VALIDATION')::integer,
        count(*) FILTER (WHERE split='TEST')::integer INTO train,validation,test
        FROM training_dataset_paged_quality_members p
        WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version,p.ordinal)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,NEW.ordinal);
    UPDATE training_dataset_lifecycle SET media_quality_proved_pages=media_quality_proved_pages+1,
        media_quality_slice_chain_sha256=NEW.quality_slice_chain_sha256,
        media_quality_train_count=media_quality_train_count+train,
        media_quality_validation_count=media_quality_validation_count+validation,
        media_quality_test_count=media_quality_test_count+test
    WHERE (tenant_id,catalog_name,schema_name,dataset_name,version)
        =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
        AND media_quality_proved_pages=NEW.ordinal;
    IF NOT FOUND THEN RAISE EXCEPTION 'Exact quality receipt lost its original progress'; END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER advance_original_paged_quality_progress
    AFTER UPDATE OF quality_slice_page_sha256,quality_slice_chain_sha256
    ON training_dataset_external_media_pages FOR EACH ROW
    WHEN (OLD.quality_slice_page_sha256 IS NULL AND NEW.quality_slice_page_sha256 IS NOT NULL)
    EXECUTE FUNCTION advance_original_paged_quality_progress();

CREATE OR REPLACE FUNCTION require_paged_quality_independent_verification() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state='PUBLISHED' AND NEW.state IS DISTINCT FROM OLD.state
        AND EXISTS(SELECT 1 FROM training_dataset_versions v
            WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
                =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
                AND v.definition_json#>>'{external_media_quality,format}'='dataset-media-quality-declarations-v2') THEN
        RAISE EXCEPTION 'Paged quality declaration requires its complete independent verified publication';
    END IF;
    RETURN NEW;
END $$;
