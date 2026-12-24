-- Producer-attested validation is not an independently executed decoder/model.
-- Only exact observed retained slice receipts advance the bounded aggregate metadata.
ALTER TABLE training_dataset_lifecycle
    ADD COLUMN media_validator_members integer NOT NULL DEFAULT 0,
    ADD COLUMN media_validator_required bigint NOT NULL DEFAULT 0,
    ADD COLUMN media_validator_present bigint NOT NULL DEFAULT 0,
    ADD COLUMN media_validator_expected bigint NOT NULL DEFAULT 0,
    ADD COLUMN media_validator_missing bigint NOT NULL DEFAULT 0,
    ADD COLUMN media_validator_categories integer NOT NULL DEFAULT 0,
    ADD COLUMN media_validator_sources integer NOT NULL DEFAULT 0,
    ADD COLUMN media_validator_regions integer NOT NULL DEFAULT 0,
    ADD COLUMN media_validator_scenes integer NOT NULL DEFAULT 0;

CREATE TABLE training_dataset_paged_validator_coverage (
    tenant_id varchar(255) NOT NULL,catalog_name varchar(255) NOT NULL,schema_name varchar(255) NOT NULL,
    dataset_name varchar(255) NOT NULL,version bigint NOT NULL,
    kind varchar(16) NOT NULL CHECK(kind IN ('category','source','region','scene')),
    value varchar(128) NOT NULL CHECK(value ~ '^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$' AND value<>'NOT_APPLICABLE'),
    PRIMARY KEY(tenant_id,catalog_name,schema_name,dataset_name,version,kind,value));

CREATE FUNCTION guard_original_paged_validator_coverage() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP<>'INSERT' OR pg_trigger_depth()<>2 THEN
        RAISE EXCEPTION 'Original validator coverage derives only from exact original page receipts'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_original_paged_validator_coverage BEFORE INSERT OR UPDATE OR DELETE
    ON training_dataset_paged_validator_coverage FOR EACH ROW EXECUTE FUNCTION guard_original_paged_validator_coverage();

CREATE FUNCTION guard_original_paged_validator_progress() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF (NEW.media_validator_members,NEW.media_validator_required,NEW.media_validator_present,
            NEW.media_validator_expected,NEW.media_validator_missing,NEW.media_validator_categories,
            NEW.media_validator_sources,NEW.media_validator_regions,NEW.media_validator_scenes)
            IS DISTINCT FROM (0,0::bigint,0::bigint,0::bigint,0::bigint,0,0,0,0) THEN
            RAISE EXCEPTION 'Original validator progress cannot be manufactured'; END IF;
        RETURN NEW;
    END IF;
    IF pg_trigger_depth()<>2 OR NEW.media_validator_members<=OLD.media_validator_members
        OR NEW.media_validator_members>OLD.media_validator_members+8
        OR NEW.media_validator_required<OLD.media_validator_required
        OR NEW.media_validator_present<OLD.media_validator_present
        OR NEW.media_validator_expected<OLD.media_validator_expected
        OR NEW.media_validator_missing<OLD.media_validator_missing
        OR NEW.media_validator_categories<OLD.media_validator_categories
        OR NEW.media_validator_sources<OLD.media_validator_sources
        OR NEW.media_validator_regions<OLD.media_validator_regions
        OR NEW.media_validator_scenes<OLD.media_validator_scenes THEN
        RAISE EXCEPTION 'Original validator progress derives only from verified page receipts'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_original_paged_validator_progress BEFORE INSERT OR UPDATE OF
    media_validator_members,media_validator_required,media_validator_present,media_validator_expected,
    media_validator_missing,media_validator_categories,media_validator_sources,media_validator_regions,media_validator_scenes
    ON training_dataset_lifecycle FOR EACH ROW EXECUTE FUNCTION guard_original_paged_validator_progress();

CREATE FUNCTION advance_original_paged_validator() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE plan jsonb; thresholds jsonb; owner text; original_member record; observation jsonb;
    l training_dataset_lifecycle; required integer; present integer; expected integer; missing integer;
    data_kind text; data_value text; minimum integer; current_count integer;
BEGIN
    SELECT v.definition_json#>'{external_media_quality,validatorPlan}',v.owner_principal INTO plan,owner
        FROM training_dataset_versions v
        WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
        =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    IF plan IS NULL THEN RETURN NULL; END IF;
    thresholds:=plan->'thresholds';
    IF jsonb_typeof(plan) IS DISTINCT FROM 'object'
        OR (plan-ARRAY['producerIdentitySha256','validatorArtifactSha256','thresholds'])<>'{}'::jsonb
        OR plan->>'producerIdentitySha256' IS DISTINCT FROM encode(sha256(
            dataset_media_proof_frame('dataset-media-validator-producer-v1')
            ||dataset_media_proof_frame(NEW.tenant_id)||dataset_media_proof_frame(owner)),'hex')
        OR coalesce(plan->>'validatorArtifactSha256','') !~ '^[a-f0-9]{64}$'
        OR jsonb_typeof(thresholds) IS DISTINCT FROM 'object'
        OR NOT (thresholds ?& ARRAY['minimumMemberRequiredPpm','minimumRequiredPpm','maximumMemberMissingSensorPpm',
            'maximumMissingSensorPpm','maximumClockDeviationNanos','minimumCategories','minimumSources',
            'minimumRegions','minimumScenes'])
        OR (thresholds-ARRAY['minimumMemberRequiredPpm','minimumRequiredPpm','maximumMemberMissingSensorPpm',
            'maximumMissingSensorPpm','maximumClockDeviationNanos','minimumCategories','minimumSources',
            'minimumRegions','minimumScenes'])<>'{}'::jsonb
        OR EXISTS(SELECT 1 FROM jsonb_each(thresholds) t(key,value)
            WHERE jsonb_typeof(t.value)<>'number' OR t.value::text !~ '^[0-9]+$'
            OR (t.key LIKE '%Ppm' AND t.value::text::numeric>1000000)
            OR (t.key IN ('minimumCategories','minimumSources','minimumRegions','minimumScenes')
                AND t.value::text::numeric>256)
            OR (t.key='maximumClockDeviationNanos' AND t.value::text::numeric>9223372036854775807)) THEN
        RAISE EXCEPTION 'Invalid original producer-attested validator plan';
    END IF;
    SELECT * INTO STRICT l FROM training_dataset_lifecycle x
        WHERE (x.tenant_id,x.catalog_name,x.schema_name,x.dataset_name,x.version)
        =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version) FOR UPDATE;
    FOR original_member IN SELECT q.value AS assignment,p.slice_sha256
        FROM jsonb_array_elements(NEW.quality_wire::jsonb->'assignments') q(value)
        JOIN training_dataset_paged_quality_members p ON
            (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version,p.ordinal,p.member_id)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,NEW.ordinal,q.value->>'memberId')
    LOOP
        observation:=original_member.assignment->'validatorObservation';
        IF jsonb_typeof(observation) IS DISTINCT FROM 'object'
            OR NOT (observation ?& ARRAY['memberId','sliceSha256','mediaValid','sourceAllowed','labelConsistent',
                'requiredFields','presentFields','expectedSensors','missingSensors','clockDeviationNanos',
                'category','source','region','scene'])
            OR (observation-ARRAY['memberId','sliceSha256','mediaValid','sourceAllowed','labelConsistent',
                'requiredFields','presentFields','expectedSensors','missingSensors','clockDeviationNanos',
                'category','source','region','scene'])<>'{}'::jsonb
            OR observation->>'memberId' IS DISTINCT FROM original_member.assignment->>'memberId'
            OR observation->>'sliceSha256' IS DISTINCT FROM original_member.slice_sha256
            OR observation->'mediaValid' IS DISTINCT FROM 'true'::jsonb
            OR observation->'sourceAllowed' IS DISTINCT FROM 'true'::jsonb
            OR observation->'labelConsistent' IS DISTINCT FROM 'true'::jsonb
            OR EXISTS(SELECT 1 FROM jsonb_each(observation) t(key,value)
                WHERE t.key IN ('requiredFields','presentFields','expectedSensors','missingSensors','clockDeviationNanos')
                    AND (jsonb_typeof(t.value)<>'number' OR t.value::text !~ '^[0-9]+$')) THEN
            RAISE EXCEPTION 'Producer-attested validator blocked original member or actual retained slice digest'; END IF;
        required:=(observation->>'requiredFields')::integer; present:=(observation->>'presentFields')::integer;
        expected:=(observation->>'expectedSensors')::integer; missing:=(observation->>'missingSensors')::integer;
        IF required NOT BETWEEN 1 AND 1000000 OR present NOT BETWEEN 0 AND required
            OR expected NOT BETWEEN 0 AND 1000000 OR missing NOT BETWEEN 0 AND expected
            OR present::bigint*1000000<required::bigint*(thresholds->>'minimumMemberRequiredPpm')::integer
            OR missing::bigint*1000000>expected::bigint*(thresholds->>'maximumMemberMissingSensorPpm')::integer
            OR (observation->>'clockDeviationNanos')::numeric>(thresholds->>'maximumClockDeviationNanos')::numeric THEN
            RAISE EXCEPTION 'Producer-attested validator blocked original member thresholds'; END IF;
        l.media_validator_members:=l.media_validator_members+1;
        l.media_validator_required:=l.media_validator_required+required;
        l.media_validator_present:=l.media_validator_present+present;
        l.media_validator_expected:=l.media_validator_expected+expected;
        l.media_validator_missing:=l.media_validator_missing+missing;
        FOR data_kind,data_value,minimum,current_count IN SELECT * FROM (VALUES
            ('category',observation->>'category',(thresholds->>'minimumCategories')::integer,l.media_validator_categories),
            ('source',observation->>'source',(thresholds->>'minimumSources')::integer,l.media_validator_sources),
            ('region',observation->>'region',(thresholds->>'minimumRegions')::integer,l.media_validator_regions),
            ('scene',observation->>'scene',(thresholds->>'minimumScenes')::integer,l.media_validator_scenes)) AS kinds(k,v,m,c)
        LOOP
            IF jsonb_typeof(observation->data_kind) IS DISTINCT FROM 'string'
                OR data_value !~ '^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$' THEN
                RAISE EXCEPTION 'Invalid opaque original validator coverage identity'; END IF;
            IF current_count>=minimum OR data_value='NOT_APPLICABLE' THEN CONTINUE; END IF;
            INSERT INTO training_dataset_paged_validator_coverage(tenant_id,catalog_name,schema_name,dataset_name,
                version,kind,value) VALUES(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,
                NEW.version,data_kind,data_value) ON CONFLICT DO NOTHING;
            IF FOUND THEN
                CASE data_kind
                    WHEN 'category' THEN l.media_validator_categories:=l.media_validator_categories+1;
                    WHEN 'source' THEN l.media_validator_sources:=l.media_validator_sources+1;
                    WHEN 'region' THEN l.media_validator_regions:=l.media_validator_regions+1;
                    WHEN 'scene' THEN l.media_validator_scenes:=l.media_validator_scenes+1;
                END CASE;
            END IF;
        END LOOP;
    END LOOP;
    UPDATE training_dataset_lifecycle SET media_validator_members=l.media_validator_members,
        media_validator_required=l.media_validator_required,media_validator_present=l.media_validator_present,
        media_validator_expected=l.media_validator_expected,media_validator_missing=l.media_validator_missing,
        media_validator_categories=l.media_validator_categories,media_validator_sources=l.media_validator_sources,
        media_validator_regions=l.media_validator_regions,media_validator_scenes=l.media_validator_scenes
    WHERE (tenant_id,catalog_name,schema_name,dataset_name,version)
        =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    RETURN NULL;
END $$;
CREATE TRIGGER advance_original_paged_validator
    AFTER UPDATE OF quality_slice_page_sha256,quality_slice_chain_sha256
    ON training_dataset_external_media_pages FOR EACH ROW
    WHEN (OLD.quality_slice_page_sha256 IS NULL AND NEW.quality_slice_page_sha256 IS NOT NULL)
    EXECUTE FUNCTION advance_original_paged_validator();

CREATE OR REPLACE FUNCTION require_dataset_quality_assignment_membership(page training_dataset_external_media_pages,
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
            OR (a.value-ARRAY['memberId','groupId','split','cohorts','validatorObservation'])<>'{}'::jsonb
            OR jsonb_typeof(a.value->'memberId') IS DISTINCT FROM 'string'
            OR a.value->>'memberId' IS DISTINCT FROM m.value->>'memberId'
            OR jsonb_typeof(a.value->'groupId') IS DISTINCT FROM 'string'
            OR btrim(a.value->>'groupId')='' OR octet_length(a.value->>'groupId')>128
            OR jsonb_typeof(a.value->'split') IS DISTINCT FROM 'string'
            OR a.value->>'split' NOT IN ('TRAIN','VALIDATION','TEST')) THEN
        RAISE EXCEPTION 'Paged quality must cover its exact original media page';
    END IF;
    IF EXISTS(SELECT 1 FROM jsonb_array_elements(payload->'assignments') a(value)
        WHERE a.value ? 'cohorts' AND (jsonb_typeof(a.value->'cohorts') IS DISTINCT FROM 'array'
            OR jsonb_array_length(a.value->'cohorts') NOT BETWEEN 1 AND 16)) THEN
        RAISE EXCEPTION 'Invalid bounded original overlapping cohorts';
    END IF;
    IF EXISTS(SELECT 1 FROM jsonb_array_elements(payload->'assignments') a(value)
        CROSS JOIN LATERAL jsonb_array_elements(a.value->'cohorts') c(value)
        WHERE jsonb_typeof(c.value) IS DISTINCT FROM 'object'
            OR NOT (c.value ?& ARRAY['id','kind','evidenceSha256'])
            OR (c.value-ARRAY['id','kind','evidenceSha256'])<>'{}'::jsonb
            OR jsonb_typeof(c.value->'id') IS DISTINCT FROM 'string'
            OR btrim(c.value->>'id')='' OR octet_length(c.value->>'id')>128
            OR jsonb_typeof(c.value->'kind') IS DISTINCT FROM 'string'
            OR c.value->>'kind' NOT IN ('DOCUMENT','EPISODE','DRIVE','REVIEWED_NEAR_DUPLICATE')
            OR jsonb_typeof(c.value->'evidenceSha256') IS DISTINCT FROM 'string'
            OR c.value->>'evidenceSha256' !~ '^[a-f0-9]{64}$')
        OR EXISTS(SELECT 1 FROM jsonb_array_elements(payload->'assignments') a(value)
            WHERE (SELECT count(*) FROM jsonb_array_elements(a.value->'cohorts'))
                <> (SELECT count(DISTINCT c.value->>'id') FROM jsonb_array_elements(a.value->'cohorts') c(value))) THEN
        RAISE EXCEPTION 'Invalid original reviewed cohort membership';
    END IF;
    IF EXISTS(SELECT 1 FROM jsonb_array_elements(payload->'assignments') a(value)
        WHERE (a.value ? 'validatorObservation')<>(header ? 'validatorPlan')
            OR (a.value ? 'validatorObservation' AND (
                jsonb_typeof(a.value->'validatorObservation') IS DISTINCT FROM 'object'
                OR a.value#>>'{validatorObservation,memberId}' IS DISTINCT FROM a.value->>'memberId'))) THEN
        RAISE EXCEPTION 'Original producer validator plan must cover every exact declared member';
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



CREATE OR REPLACE FUNCTION original_paged_quality_policy_sha256(policy jsonb) RETURNS text LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT encode(sha256(dataset_media_proof_frame('dataset-paged-quality-policy-v2')
        ||dataset_media_proof_frame(policy->>'revision')||dataset_media_proof_frame(policy->>'memberCount')
        ||dataset_media_proof_frame(policy->>'rootSha256')
        ||dataset_media_proof_frame(jsonb_array_length(policy->'allowedUses')::text)
        ||(SELECT string_agg(dataset_media_proof_frame(u),''::bytea ORDER BY u COLLATE "C")
            FROM jsonb_array_elements_text(policy->'allowedUses') AS uses(u))
        ||dataset_media_proof_frame((SELECT count(*)::text FROM jsonb_each(policy->'minimumCounts')))
        ||(SELECT string_agg(dataset_media_proof_frame(k)||dataset_media_proof_frame(v),''::bytea ORDER BY k COLLATE "C")
            FROM jsonb_each_text(policy->'minimumCounts') AS minima(k,v))
        ||CASE WHEN policy ? 'validatorPlan' THEN
            dataset_media_proof_frame('producer-attested-validator-v1')
            ||dataset_media_proof_frame(policy#>>'{validatorPlan,producerIdentitySha256}')
            ||dataset_media_proof_frame(policy#>>'{validatorPlan,validatorArtifactSha256}')
            ||(SELECT string_agg(dataset_media_proof_frame(policy->'validatorPlan'->'thresholds'->>k),
                ''::bytea ORDER BY ordinal) FROM unnest(ARRAY['minimumMemberRequiredPpm','minimumRequiredPpm',
                'maximumMemberMissingSensorPpm','maximumMissingSensorPpm','maximumClockDeviationNanos',
                'minimumCategories','minimumSources','minimumRegions','minimumScenes']) WITH ORDINALITY t(k,ordinal))
            ELSE ''::bytea END),'hex')
$$;


CREATE OR REPLACE FUNCTION original_paged_quality_decision(policy jsonb, lifecycle training_dataset_lifecycle,
    definition_hash text, root_hash text) RETURNS jsonb LANGUAGE plpgsql STABLE AS $$
BEGIN
    IF NOT lifecycle.media_quality_scan_complete
        OR lifecycle.media_quality_scanned_members<>(policy->>'memberCount')::integer
        OR lifecycle.media_authority_checked_pages<>lifecycle.media_proved_pages
        OR NOT EXISTS(SELECT 1 FROM pangrova_authorization_revision a
            WHERE a.singleton AND a.revision=lifecycle.media_authority_revision) THEN
        RAISE EXCEPTION 'Original quality receipt requires complete current global proof'; END IF;
    IF EXISTS(SELECT 1 FROM training_dataset_paged_quality_cohorts c
        WHERE (c.tenant_id,c.catalog_name,c.schema_name,c.dataset_name,c.version)
            =(lifecycle.tenant_id,lifecycle.catalog_name,lifecycle.schema_name,lifecycle.dataset_name,lifecycle.version)
            AND c.member_count=1) THEN
        RAISE EXCEPTION 'Frozen media quality blocked publication: INCOMPLETE_REVIEWED_COHORT'; END IF;
    IF policy ? 'validatorPlan' AND (
        lifecycle.media_validator_members<>(policy->>'memberCount')::integer
        OR lifecycle.media_validator_present::numeric*1000000<lifecycle.media_validator_required::numeric
            *(policy#>>'{validatorPlan,thresholds,minimumRequiredPpm}')::integer
        OR lifecycle.media_validator_missing::numeric*1000000>lifecycle.media_validator_expected::numeric
            *(policy#>>'{validatorPlan,thresholds,maximumMissingSensorPpm}')::integer
        OR lifecycle.media_validator_categories<(policy#>>'{validatorPlan,thresholds,minimumCategories}')::integer
        OR lifecycle.media_validator_sources<(policy#>>'{validatorPlan,thresholds,minimumSources}')::integer
        OR lifecycle.media_validator_regions<(policy#>>'{validatorPlan,thresholds,minimumRegions}')::integer
        OR lifecycle.media_validator_scenes<(policy#>>'{validatorPlan,thresholds,minimumScenes}')::integer) THEN
        RAISE EXCEPTION 'Producer-attested validator blocked original aggregate coverage or weighted thresholds'; END IF;
    RETURN jsonb_build_object('algorithm','dataset-media-exact-v2','definitionSha256',definition_hash,
        'proofRootSha256',root_hash,'policySha256',original_paged_quality_policy_sha256(policy),
        'allowedUses',(SELECT jsonb_agg(u ORDER BY u COLLATE "C") FROM jsonb_array_elements_text(policy->'allowedUses') t(u)),
        'splitCounts',jsonb_strip_nulls(jsonb_build_object('TRAIN',nullif(lifecycle.media_quality_train_count,0),
            'VALIDATION',nullif(lifecycle.media_quality_validation_count,0),'TEST',nullif(lifecycle.media_quality_test_count,0))),
        'sliceDigestsSha256',lifecycle.media_quality_slice_chain_sha256);
END $$;
