-- Original durable V59/V104 authorization revision, not an invented policy epoch.
-- Preserve all rooted historical bytes and independently verified physical proofs.
ALTER TABLE training_dataset_lifecycle
    ADD COLUMN media_authority_revision bigint,
    ADD COLUMN media_authority_subject_sha256 varchar(64),
    ADD COLUMN media_authority_generation bigint NOT NULL DEFAULT 0,
    ADD COLUMN media_authority_checked_pages integer NOT NULL DEFAULT 0,
    ADD CONSTRAINT chk_dataset_paged_media_authority CHECK (
        media_authority_generation>=0
        AND media_authority_checked_pages BETWEEN 0 AND media_proved_pages
        AND ((media_authority_generation=0 AND media_authority_revision IS NULL
                AND media_authority_subject_sha256 IS NULL AND media_authority_checked_pages=0)
            OR (media_authority_generation>0 AND media_authority_revision>0
                AND media_authority_subject_sha256 ~ '^[a-f0-9]{64}$'
                AND media_authority_revision IS NOT NULL AND media_authority_subject_sha256 IS NOT NULL)));

ALTER TABLE training_dataset_external_media_pages
    ADD COLUMN authorization_revision bigint,
    ADD COLUMN authorization_subject_sha256 varchar(64),
    ADD COLUMN authorization_generation bigint,
    ADD CONSTRAINT chk_dataset_media_page_authority CHECK (
        (authorization_revision IS NULL AND authorization_subject_sha256 IS NULL AND authorization_generation IS NULL)
        OR (members IS NOT NULL AND page_sha256 IS NOT NULL AND authorization_revision IS NOT NULL
            AND authorization_revision>0 AND authorization_subject_sha256 IS NOT NULL
            AND authorization_subject_sha256 ~ '^[a-f0-9]{64}$'
            AND authorization_generation IS NOT NULL AND authorization_generation>0));

ALTER TABLE training_dataset_external_media_roots
    ADD COLUMN publication_authorization_revision bigint,
    ADD COLUMN publication_authorization_subject_sha256 varchar(64),
    ADD COLUMN publication_authorization_generation bigint,
    ADD CONSTRAINT chk_dataset_media_root_authority CHECK (
        (publication_authorization_revision IS NULL AND publication_authorization_subject_sha256 IS NULL
            AND publication_authorization_generation IS NULL)
        OR (page_merkle_sha256 IS NOT NULL AND publication_authorization_revision IS NOT NULL
            AND publication_authorization_revision>0 AND publication_authorization_subject_sha256 IS NOT NULL
            AND publication_authorization_subject_sha256 ~ '^[a-f0-9]{64}$'
            AND publication_authorization_generation IS NOT NULL AND publication_authorization_generation>0));

CREATE FUNCTION guard_dataset_media_authority_progress() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE current_revision bigint;
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.media_authority_generation<>0 OR NEW.media_authority_checked_pages<>0 THEN
            RAISE EXCEPTION 'Media authorization witness must originate from current original owner checks';
        END IF;
        RETURN NEW;
    END IF;
    IF (NEW.media_authority_revision,NEW.media_authority_subject_sha256,NEW.media_authority_generation,
            NEW.media_authority_checked_pages)
        IS NOT DISTINCT FROM (OLD.media_authority_revision,OLD.media_authority_subject_sha256,
            OLD.media_authority_generation,OLD.media_authority_checked_pages) THEN RETURN NEW; END IF;
    SELECT revision INTO STRICT current_revision FROM pangrova_authorization_revision WHERE singleton;
    IF NEW.state<>'PUBLISHING' OR NEW.pin_state<>'PINNED'
        OR NEW.media_authority_revision IS DISTINCT FROM current_revision THEN
        RAISE EXCEPTION 'Current media authorization witness requires its original publishing owner';
    END IF;
    IF (NEW.media_authority_revision,NEW.media_authority_subject_sha256)
        IS DISTINCT FROM (OLD.media_authority_revision,OLD.media_authority_subject_sha256) THEN
        IF NEW.media_authority_generation<>OLD.media_authority_generation+1 OR NEW.media_authority_checked_pages<>0
            OR current_setting('pangrova.paged_media_authority_begin',TRUE)
                IS DISTINCT FROM concat(current_revision,':',NEW.media_authority_subject_sha256) THEN
            RAISE EXCEPTION 'Only current original authority can reset metadata checks';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.media_authority_generation<>OLD.media_authority_generation OR pg_trigger_depth()<>2
        OR NEW.media_authority_checked_pages<>OLD.media_authority_checked_pages+1
        OR NOT EXISTS(SELECT 1 FROM training_dataset_external_media_pages p
            WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version,p.ordinal)
                =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,
                    OLD.media_authority_checked_pages)
                AND p.members IS NOT NULL AND p.authorization_revision=NEW.media_authority_revision
                AND p.authorization_subject_sha256=NEW.media_authority_subject_sha256
                AND p.authorization_generation=NEW.media_authority_generation) THEN
        RAISE EXCEPTION 'Current media authorization coverage advances only from its original checked page';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_dataset_media_authority_progress
    BEFORE INSERT OR UPDATE OF media_authority_revision,media_authority_subject_sha256,media_authority_generation,
        media_authority_checked_pages ON training_dataset_lifecycle
    FOR EACH ROW EXECUTE FUNCTION guard_dataset_media_authority_progress();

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

CREATE FUNCTION advance_dataset_media_authority_progress() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE training_dataset_lifecycle SET media_authority_checked_pages=media_authority_checked_pages+1
    WHERE (tenant_id,catalog_name,schema_name,dataset_name,version)
        =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
        AND media_authority_checked_pages=NEW.ordinal AND media_authority_revision=NEW.authorization_revision
        AND media_authority_subject_sha256=NEW.authorization_subject_sha256
        AND media_authority_generation=NEW.authorization_generation;
    IF NOT FOUND THEN RAISE EXCEPTION 'Current Stage check lost its original owner'; END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER advance_dataset_media_authority_progress
    AFTER UPDATE OF authorization_revision,authorization_subject_sha256,authorization_generation
    ON training_dataset_external_media_pages FOR EACH ROW
    WHEN ((OLD.authorization_revision,OLD.authorization_subject_sha256,OLD.authorization_generation)
        IS DISTINCT FROM (NEW.authorization_revision,NEW.authorization_subject_sha256,NEW.authorization_generation))
    EXECUTE FUNCTION advance_dataset_media_authority_progress();

CREATE FUNCTION guard_paged_dataset_media_authorization_root() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE auth_version bigint; auth_subject text; auth_generation bigint;
BEGIN
    IF NEW.page_merkle_sha256 IS NULL THEN
        IF NEW.publication_authorization_revision IS NOT NULL
            OR NEW.publication_authorization_subject_sha256 IS NOT NULL
            OR NEW.publication_authorization_generation IS NOT NULL THEN
            RAISE EXCEPTION 'Historical media format cannot manufacture a paged authorization receipt';
        END IF;
        RETURN NEW;
    END IF;
    PERFORM pg_advisory_xact_lock_shared(207578817,1);
    SELECT l.media_authority_revision,l.media_authority_subject_sha256,l.media_authority_generation
        INTO auth_version,auth_subject,auth_generation
        FROM training_dataset_lifecycle l JOIN pangrova_authorization_revision a ON a.singleton
        WHERE (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
            AND l.state='PUBLISHING' AND l.pin_state='PINNED'
            AND l.media_authority_checked_pages=l.media_proved_pages
            AND l.media_proved_pages=l.media_declared_pages
            AND l.media_authority_generation>0 AND l.media_authority_revision=a.revision
            AND l.media_authority_subject_sha256=current_setting('pangrova.paged_media_authority_subject',TRUE)
        FOR UPDATE OF l;
    IF NOT FOUND THEN RAISE EXCEPTION 'Paged media root lacks complete current original Stage authorization'; END IF;
    NEW.publication_authorization_revision:=auth_version;
    NEW.publication_authorization_subject_sha256:=auth_subject;
    NEW.publication_authorization_generation:=auth_generation;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_paged_dataset_media_authorization_root
    BEFORE INSERT ON training_dataset_external_media_roots
    FOR EACH ROW EXECUTE FUNCTION guard_paged_dataset_media_authorization_root();

-- Historical PUBLISHED roots remain readable; an old pending root cannot be promoted
-- after migration without a new authentic current Stage admission receipt.
CREATE FUNCTION require_paged_dataset_media_current_authorization() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state='PUBLISHED' AND OLD.state<>'PUBLISHED'
        AND EXISTS(SELECT 1 FROM training_dataset_versions v
            WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
                =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
                AND v.definition_json#>>'{external_media,format}'='dataset-media-declarations-v2')
        AND NOT EXISTS(SELECT 1 FROM training_dataset_external_media_roots r
            JOIN pangrova_authorization_revision a ON a.singleton
            WHERE (r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version)
                =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
                AND r.publication_authorization_revision=NEW.media_authority_revision
                AND r.publication_authorization_revision=a.revision
                AND r.publication_authorization_subject_sha256=NEW.media_authority_subject_sha256
                AND r.publication_authorization_generation=NEW.media_authority_generation
                AND r.publication_authorization_subject_sha256=
                    current_setting('pangrova.paged_media_authority_subject',TRUE)
                AND NEW.media_authority_checked_pages=NEW.media_proved_pages
                AND NEW.media_proved_pages=NEW.media_declared_pages) THEN
        RAISE EXCEPTION 'Paged media publication lacks authentic current Stage admission receipt';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER require_paged_dataset_media_current_authorization
    BEFORE UPDATE OF state ON training_dataset_lifecycle
    FOR EACH ROW EXECUTE FUNCTION require_paged_dataset_media_current_authorization();
