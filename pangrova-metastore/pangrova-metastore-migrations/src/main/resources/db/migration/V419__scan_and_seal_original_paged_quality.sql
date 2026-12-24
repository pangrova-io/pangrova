-- Original immutable quality roster, bounded global overlap verification.
ALTER TABLE training_dataset_lifecycle
    ADD COLUMN media_quality_scanned_members integer NOT NULL DEFAULT 0,
    ADD COLUMN media_quality_scan_digest varchar(64),
    ADD COLUMN media_quality_scan_start bigint,
    ADD COLUMN media_quality_scan_member text,
    ADD COLUMN media_quality_scan_train_end bigint NOT NULL DEFAULT 0,
    ADD COLUMN media_quality_scan_validation_end bigint NOT NULL DEFAULT 0,
    ADD COLUMN media_quality_scan_test_end bigint NOT NULL DEFAULT 0,
    ADD COLUMN media_quality_scan_complete boolean NOT NULL DEFAULT FALSE;

CREATE FUNCTION scan_original_paged_quality() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE policy jsonb; item record; members integer; count_seen integer:=0;
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.media_quality_scanned_members<>0 OR NEW.media_quality_scan_digest IS NOT NULL
            OR NEW.media_quality_scan_start IS NOT NULL OR NEW.media_quality_scan_member IS NOT NULL
            OR NEW.media_quality_scan_train_end<>0 OR NEW.media_quality_scan_validation_end<>0
            OR NEW.media_quality_scan_test_end<>0 OR NEW.media_quality_scan_complete THEN
            RAISE EXCEPTION 'Original quality scan cannot be manufactured'; END IF;
        RETURN NEW;
    END IF;
    IF (NEW.media_quality_scan_digest,NEW.media_quality_scan_start,NEW.media_quality_scan_member,
        NEW.media_quality_scan_train_end,NEW.media_quality_scan_validation_end,NEW.media_quality_scan_test_end,
        NEW.media_quality_scan_complete) IS DISTINCT FROM
        (OLD.media_quality_scan_digest,OLD.media_quality_scan_start,OLD.media_quality_scan_member,
        OLD.media_quality_scan_train_end,OLD.media_quality_scan_validation_end,OLD.media_quality_scan_test_end,
        OLD.media_quality_scan_complete) THEN RAISE EXCEPTION 'Original quality cursor cannot be manufactured'; END IF;
    IF NEW.media_quality_scanned_members=OLD.media_quality_scanned_members THEN RETURN NEW; END IF;
    IF NEW.media_quality_scanned_members<>OLD.media_quality_scanned_members+1
        OR OLD.media_quality_scan_complete OR OLD.state<>'PUBLISHING' OR OLD.pin_state<>'PINNED'
        OR current_setting('pangrova.paged_media_authority_subject',true) IS DISTINCT FROM OLD.media_authority_subject_sha256
        OR OLD.media_authority_checked_pages<>OLD.media_proved_pages
        OR OLD.media_quality_proved_pages<>OLD.media_proved_pages
        OR NOT EXISTS(SELECT 1 FROM pangrova_authorization_revision a
            WHERE a.singleton AND a.revision=OLD.media_authority_revision) THEN
        RAISE EXCEPTION 'Original quality scan needs complete current immutable proof';
    END IF;
    SELECT v.definition_json->'external_media_quality' INTO policy FROM training_dataset_versions v
        WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
        =(OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version);
    members:=(policy->>'memberCount')::integer;
    IF policy->>'format' IS DISTINCT FROM 'dataset-media-quality-declarations-v2'
        OR members IS NULL OR OLD.media_quality_proved_pages<>(members+7)/8
        OR OLD.media_quality_train_count+OLD.media_quality_validation_count+OLD.media_quality_test_count<>members
        OR OLD.media_quality_train_count<coalesce((policy#>>'{minimumCounts,TRAIN}')::integer,0)
        OR OLD.media_quality_validation_count<coalesce((policy#>>'{minimumCounts,VALIDATION}')::integer,0)
        OR OLD.media_quality_test_count<coalesce((policy#>>'{minimumCounts,TEST}')::integer,0) THEN
        RAISE EXCEPTION 'Frozen media quality blocked publication: INCOMPLETE_OR_INSUFFICIENT_MEMBERS';
    END IF;
    FOR item IN SELECT p.object_sha256,p.slice_start,p.slice_end,p.member_id,p.split
        FROM training_dataset_paged_quality_members p
        WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)
        =(OLD.tenant_id,OLD.catalog_name,OLD.schema_name,OLD.dataset_name,OLD.version)
        AND (p.object_sha256,p.slice_start,p.member_id COLLATE "C")>
            (coalesce(OLD.media_quality_scan_digest,''),coalesce(OLD.media_quality_scan_start,0),
             coalesce(OLD.media_quality_scan_member,'') COLLATE "C")
        ORDER BY p.object_sha256,p.slice_start,p.member_id COLLATE "C" LIMIT 128
    LOOP
        IF NEW.media_quality_scan_digest IS DISTINCT FROM item.object_sha256 THEN
            NEW.media_quality_scan_train_end:=0; NEW.media_quality_scan_validation_end:=0;
            NEW.media_quality_scan_test_end:=0;
        END IF;
        IF (item.split<>'TRAIN' AND NEW.media_quality_scan_train_end>item.slice_start)
            OR (item.split<>'VALIDATION' AND NEW.media_quality_scan_validation_end>item.slice_start)
            OR (item.split<>'TEST' AND NEW.media_quality_scan_test_end>item.slice_start) THEN
            RAISE EXCEPTION 'Frozen media quality blocked publication: CROSS_SPLIT_OVERLAP';
        END IF;
        CASE item.split
            WHEN 'TRAIN' THEN NEW.media_quality_scan_train_end:=greatest(NEW.media_quality_scan_train_end,item.slice_end);
            WHEN 'VALIDATION' THEN NEW.media_quality_scan_validation_end:=greatest(NEW.media_quality_scan_validation_end,item.slice_end);
            WHEN 'TEST' THEN NEW.media_quality_scan_test_end:=greatest(NEW.media_quality_scan_test_end,item.slice_end);
        END CASE;
        NEW.media_quality_scan_digest:=item.object_sha256;
        NEW.media_quality_scan_start:=item.slice_start;
        NEW.media_quality_scan_member:=item.member_id;
        count_seen:=count_seen+1;
    END LOOP;
    NEW.media_quality_scanned_members:=OLD.media_quality_scanned_members+count_seen;
    IF count_seen=0 OR NEW.media_quality_scanned_members>members
        OR (count_seen<128 AND NEW.media_quality_scanned_members<>members) THEN
        RAISE EXCEPTION 'Original quality scan differs from complete proof cardinality';
    END IF;
    NEW.media_quality_scan_complete:=NEW.media_quality_scanned_members=members;
    RETURN NEW;
END $$;
CREATE TRIGGER scan_original_paged_quality BEFORE INSERT OR UPDATE OF
    media_quality_scanned_members,media_quality_scan_digest,media_quality_scan_start,media_quality_scan_member,
    media_quality_scan_train_end,media_quality_scan_validation_end,media_quality_scan_test_end,media_quality_scan_complete
    ON training_dataset_lifecycle FOR EACH ROW EXECUTE FUNCTION scan_original_paged_quality();

CREATE FUNCTION original_paged_quality_policy_sha256(policy jsonb) RETURNS text LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT encode(sha256(dataset_media_proof_frame('dataset-paged-quality-policy-v2')
        ||dataset_media_proof_frame(policy->>'revision')||dataset_media_proof_frame(policy->>'memberCount')
        ||dataset_media_proof_frame(policy->>'rootSha256')
        ||dataset_media_proof_frame(jsonb_array_length(policy->'allowedUses')::text)
        ||(SELECT string_agg(dataset_media_proof_frame(u),''::bytea ORDER BY u COLLATE "C")
            FROM jsonb_array_elements_text(policy->'allowedUses') AS uses(u))
        ||dataset_media_proof_frame((SELECT count(*)::text FROM jsonb_each(policy->'minimumCounts')))
        ||(SELECT string_agg(dataset_media_proof_frame(k)||dataset_media_proof_frame(v),''::bytea ORDER BY k COLLATE "C")
            FROM jsonb_each_text(policy->'minimumCounts') AS minima(k,v))),'hex')
$$;

CREATE FUNCTION original_paged_quality_decision(policy jsonb, lifecycle training_dataset_lifecycle,
    definition_hash text, root_hash text) RETURNS jsonb LANGUAGE plpgsql STABLE AS $$
BEGIN
    IF NOT lifecycle.media_quality_scan_complete
        OR lifecycle.media_quality_scanned_members<>(policy->>'memberCount')::integer
        OR lifecycle.media_authority_checked_pages<>lifecycle.media_proved_pages
        OR NOT EXISTS(SELECT 1 FROM pangrova_authorization_revision a
            WHERE a.singleton AND a.revision=lifecycle.media_authority_revision) THEN
        RAISE EXCEPTION 'Original quality receipt requires complete current global proof'; END IF;
    RETURN jsonb_build_object('algorithm','dataset-media-exact-v2','definitionSha256',definition_hash,
        'proofRootSha256',root_hash,'policySha256',original_paged_quality_policy_sha256(policy),
        'allowedUses',(SELECT jsonb_agg(u ORDER BY u COLLATE "C") FROM jsonb_array_elements_text(policy->'allowedUses') t(u)),
        'splitCounts',jsonb_strip_nulls(jsonb_build_object('TRAIN',nullif(lifecycle.media_quality_train_count,0),
            'VALIDATION',nullif(lifecycle.media_quality_validation_count,0),'TEST',nullif(lifecycle.media_quality_test_count,0))),
        'sliceDigestsSha256',lifecycle.media_quality_slice_chain_sha256);
END $$;
CREATE OR REPLACE FUNCTION guard_dataset_external_media_quality_decision() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    expected_policy JSONB;
    decision JSONB := NEW.quality_decision;
    expected_uses JSONB;
    measured_uses JSONB;
    expected_splits JSONB;
    l training_dataset_lifecycle;
BEGIN
    SELECT v.definition_json->'external_media_quality' INTO expected_policy
        FROM training_dataset_versions v
        WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
            = (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);

    IF expected_policy->>'format'='dataset-media-quality-declarations-v2' THEN
        SELECT * INTO l FROM training_dataset_lifecycle retained
        WHERE (retained.tenant_id,retained.catalog_name,retained.schema_name,retained.dataset_name,retained.version)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
        IF decision IS DISTINCT FROM original_paged_quality_decision(expected_policy,l,NEW.definition_sha256,
            NEW.root_sha256) THEN RAISE EXCEPTION 'Original paged quality receipt differs from verified proof'; END IF;
        RETURN NEW;
    END IF;
    IF (expected_policy IS NOT NULL) <> (decision IS NOT NULL) THEN
        RAISE EXCEPTION 'Declared external media quality requires its original passing decision';
    END IF;

    IF decision IS NOT NULL AND (
        jsonb_typeof(decision) IS DISTINCT FROM 'object'
        OR decision->>'algorithm' IS DISTINCT FROM 'dataset-media-exact-v1'
        OR decision->>'definitionSha256' IS DISTINCT FROM NEW.definition_sha256
        OR decision->>'proofRootSha256' IS DISTINCT FROM NEW.root_sha256
        OR coalesce(decision->>'policySha256','') !~ '^[a-f0-9]{64}$'
        OR jsonb_typeof(decision->'allowedUses') IS DISTINCT FROM 'array'
        OR jsonb_typeof(decision->'splitCounts') IS DISTINCT FROM 'object'
    ) THEN
        RAISE EXCEPTION 'External media quality decision differs from its original immutable proof';
    END IF;

    IF decision IS NOT NULL THEN
        SELECT jsonb_agg(to_jsonb(use_name) ORDER BY use_name) INTO expected_uses
            FROM jsonb_array_elements_text(expected_policy->'allowedUses') AS usage(use_name);
        SELECT jsonb_agg(to_jsonb(use_name) ORDER BY use_name) INTO measured_uses
            FROM jsonb_array_elements_text(decision->'allowedUses') AS usage(use_name);
        SELECT jsonb_object_agg(split, members) INTO expected_splits
            FROM (SELECT item->>'split' AS split, count(*) AS members
                    FROM jsonb_array_elements(expected_policy->'assignments') AS item
                    GROUP BY item->>'split') AS counts;
        IF expected_uses IS NULL OR expected_uses IS DISTINCT FROM measured_uses
            OR expected_splits IS NULL OR expected_splits IS DISTINCT FROM decision->'splitCounts' THEN
            RAISE EXCEPTION 'External media quality decision does not match its immutable policy';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;


CREATE OR REPLACE FUNCTION require_paged_quality_independent_verification() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state='PUBLISHED' AND NEW.state IS DISTINCT FROM OLD.state
        AND EXISTS(SELECT 1 FROM training_dataset_versions v
            WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
                =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
                AND v.definition_json#>>'{external_media_quality,format}'='dataset-media-quality-declarations-v2')
        AND NOT EXISTS(SELECT 1 FROM training_dataset_external_media_roots r
            JOIN training_dataset_versions v USING(tenant_id,catalog_name,schema_name,dataset_name,version)
            WHERE (r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version)
                =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
            AND r.quality_decision=original_paged_quality_decision(v.definition_json->'external_media_quality',
                OLD,r.definition_sha256,r.root_sha256)) THEN
        RAISE EXCEPTION 'Paged quality requires its complete independent passing receipt';
    END IF;
    RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION guard_dataset_media_authority_progress() RETURNS trigger LANGUAGE plpgsql AS $$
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
    IF (NEW.state<>'PUBLISHING' AND (NEW.state<>'PUBLISHED' OR NOT EXISTS(
        SELECT 1 FROM training_dataset_external_media_roots r
        WHERE (r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version)
          =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version)
          AND r.quality_decision->>'algorithm'='dataset-media-exact-v2'))) OR NEW.pin_state<>'PINNED'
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
                AND (l.state='PUBLISHING' OR (l.state='PUBLISHED' AND EXISTS(
                    SELECT 1 FROM training_dataset_external_media_roots r
                    WHERE (r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version)
                      =(l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
                      AND r.quality_decision->>'algorithm'='dataset-media-exact-v2')))
                AND l.pin_state='PINNED' AND l.external_media_intake_required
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
