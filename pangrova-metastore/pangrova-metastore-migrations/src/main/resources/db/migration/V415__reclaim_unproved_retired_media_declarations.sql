-- Reclaim only never-published, never-verified declaration metadata after the original owner drains.
-- Audit counts survive reclamation, while proof-bearing pages/nodes and published root history never change.
ALTER TABLE training_dataset_lifecycle
    ADD COLUMN media_discarded_declaration_pages integer NOT NULL DEFAULT 0,
    ADD COLUMN media_declaration_discarded_at timestamptz,
    ADD CONSTRAINT chk_dataset_media_discarded_pages CHECK (
        media_discarded_declaration_pages BETWEEN 0 AND media_declared_pages-media_proved_pages
        AND (media_discarded_declaration_pages=0)=(media_declaration_discarded_at IS NULL));

CREATE INDEX idx_dataset_retired_unproved_media ON training_dataset_lifecycle
    (updated_at,tenant_id,catalog_name,schema_name,dataset_name,version)
    WHERE state='RETIRED' AND external_media_intake_required
        AND media_discarded_declaration_pages<media_declared_pages-media_proved_pages;

CREATE INDEX idx_dataset_unproved_declaration_reclaim ON training_dataset_external_media_pages
    (tenant_id,catalog_name,schema_name,dataset_name,version,ordinal)
    WHERE members IS NULL AND page_sha256 IS NULL AND declaration IS NOT NULL;

CREATE FUNCTION dataset_media_unproved_intake_retired(
    owner_tenant text,owner_catalog text,owner_schema text,owner_dataset text,owner_version bigint)
RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS(SELECT 1 FROM training_dataset_lifecycle l
        WHERE (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
            =(owner_tenant,owner_catalog,owner_schema,owner_dataset,owner_version)
        AND l.state='RETIRED' AND l.external_media_intake_required AND l.read_strategy='SNAPSHOT'
        AND l.snapshot_manifest_sha256 IS NULL AND l.job_id IS NULL
        AND l.pin_state IN ('ABSENT','RELEASED')
        AND NOT EXISTS (SELECT 1 FROM training_dataset_external_media_roots r
            WHERE (r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version)
                =(l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version))
        AND NOT EXISTS (SELECT 1 FROM training_dataset_read_leases r
            WHERE (r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version)
                =(l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version) AND r.state<>'DRAINED')
        AND EXISTS (SELECT 1 FROM dataset_source_retention_members m
            WHERE (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version)
                =(l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version))
        AND NOT EXISTS (SELECT 1 FROM dataset_source_retention_members m
            WHERE (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version)
                =(l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
            AND NOT ((l.pin_state='ABSENT' AND m.pin_state='ABSENT' AND m.release_claim_id IS NULL
                    AND m.release_ack_at IS NULL AND m.release_claimed_at IS NULL AND m.release_action IS NULL)
                OR (l.pin_state='RELEASED' AND m.pin_state='RELEASED' AND m.release_claim_id IS NOT NULL
                    AND m.release_ack_at IS NOT NULL AND m.release_claimed_at IS NOT NULL
                    AND m.release_action IS NOT NULL))));
$$;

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

CREATE FUNCTION record_discarded_dataset_media_declaration() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE training_dataset_lifecycle SET
        media_discarded_declaration_pages=media_discarded_declaration_pages+1,
        media_declaration_discarded_at=clock_timestamp()
    WHERE (tenant_id,catalog_name,schema_name,dataset_name,version)
        =(OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version);
    IF NOT FOUND THEN RAISE EXCEPTION 'Discarded declaration lost its original owner'; END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER record_discarded_dataset_media_declaration
    AFTER DELETE ON training_dataset_external_media_pages FOR EACH ROW
    EXECUTE FUNCTION record_discarded_dataset_media_declaration();

CREATE FUNCTION guard_discarded_dataset_media_declarations() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.media_discarded_declaration_pages<>0 OR NEW.media_declaration_discarded_at IS NOT NULL THEN
            RAISE EXCEPTION 'Discard audit must originate from the original retired media page';
        END IF;
        RETURN NEW;
    END IF;
    IF (NEW.media_discarded_declaration_pages,NEW.media_declaration_discarded_at)
        IS DISTINCT FROM (OLD.media_discarded_declaration_pages,OLD.media_declaration_discarded_at)
        AND (pg_trigger_depth()<>2
            OR NEW.media_discarded_declaration_pages<>OLD.media_discarded_declaration_pages+1
            OR NEW.media_declaration_discarded_at IS NULL) THEN
        RAISE EXCEPTION 'Discard audit must originate from the original retired media page';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_discarded_dataset_media_declarations
    BEFORE INSERT OR UPDATE OF media_discarded_declaration_pages,media_declaration_discarded_at
    ON training_dataset_lifecycle FOR EACH ROW EXECUTE FUNCTION guard_discarded_dataset_media_declarations();
