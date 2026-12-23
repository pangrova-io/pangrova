-- Extend the original producer-attested quality authority, never derive event time from a custody timestamp.
-- Reuse the protected threshold-capped coverage relation; old policy bytes and existing receipts are unchanged.
ALTER TABLE training_dataset_paged_validator_coverage
    DROP CONSTRAINT training_dataset_paged_validator_coverage_kind_check,
    ADD CONSTRAINT training_dataset_paged_validator_coverage_kind_check
        CHECK(kind IN ('category','source','region','scene','time'));

CREATE OR REPLACE FUNCTION advance_original_paged_validator() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE plan jsonb; thresholds jsonb; owner text; original_member record; observation jsonb;
    l training_dataset_lifecycle; required integer; present integer; expected integer; missing integer;
    data_kind text; data_value text; minimum integer; current_count integer;
    time_plan jsonb; observed_time jsonb; time_start bigint; time_stop bigint; time_width bigint;
    time_minimum integer; time_count integer; event_epoch bigint; time_bucket text;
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
            'minimumRegions','minimumScenes','timeCoverage'])<>'{}'::jsonb
        OR EXISTS(SELECT 1 FROM jsonb_each(thresholds-'timeCoverage') t(key,value)
            WHERE jsonb_typeof(t.value)<>'number' OR t.value::text !~ '^[0-9]+$'
            OR (t.key LIKE '%Ppm' AND t.value::text::numeric>1000000)
            OR (t.key IN ('minimumCategories','minimumSources','minimumRegions','minimumScenes')
                AND t.value::text::numeric>256)
            OR (t.key='maximumClockDeviationNanos' AND t.value::text::numeric>9223372036854775807)) THEN
        RAISE EXCEPTION 'Invalid original producer-attested validator plan';
    END IF;
    IF thresholds ? 'timeCoverage' THEN
        time_plan:=thresholds->'timeCoverage';
        IF jsonb_typeof(time_plan) IS DISTINCT FROM 'object'
            OR NOT (time_plan ?& ARRAY['windowStartEpochMillis','windowEndEpochMillis','bucketMillis','minimumBuckets'])
            OR (time_plan-ARRAY['windowStartEpochMillis','windowEndEpochMillis','bucketMillis','minimumBuckets'])
                <>'{}'::jsonb
            OR EXISTS(SELECT 1 FROM jsonb_each(time_plan) t(key,value)
                WHERE jsonb_typeof(t.value)<>'number' OR t.value::text !~ '^-?[0-9]+$'
                    OR t.value::text::numeric NOT BETWEEN -315537897599999 AND 315537897599999) THEN
            RAISE EXCEPTION 'Invalid original UTC time coverage horizon'; END IF;
        time_start:=(time_plan->>'windowStartEpochMillis')::bigint;
        time_stop:=(time_plan->>'windowEndEpochMillis')::bigint;
        time_width:=(time_plan->>'bucketMillis')::bigint;
        IF time_start NOT BETWEEN -62135596800000 AND 253402300799999
            OR time_stop NOT BETWEEN -62135596800000 AND 253402300799999
            OR time_stop<=time_start OR time_width<=0 OR time_width>time_stop-time_start
            OR (time_plan->>'minimumBuckets')::bigint NOT BETWEEN 1 AND 256 THEN
            RAISE EXCEPTION 'Invalid original UTC time coverage bounds'; END IF;
        time_minimum:=(time_plan->>'minimumBuckets')::integer;
        IF time_minimum>1+(time_stop-time_start-1)/time_width THEN
            RAISE EXCEPTION 'Invalid original UTC minimum bucket count'; END IF;
    END IF;
    SELECT * INTO STRICT l FROM training_dataset_lifecycle x
        WHERE (x.tenant_id,x.catalog_name,x.schema_name,x.dataset_name,x.version)
        =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version) FOR UPDATE;
    IF time_plan IS NOT NULL THEN
        SELECT count(*)::integer INTO time_count FROM training_dataset_paged_validator_coverage c
        WHERE (c.tenant_id,c.catalog_name,c.schema_name,c.dataset_name,c.version,c.kind)
            =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,'time');
    END IF;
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
                'category','source','region','scene','eventTime'])<>'{}'::jsonb
            OR (observation ? 'eventTime')<>(time_plan IS NOT NULL)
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
        -- Never derive event time from a Stage revision, import clock, or a guessed span.
        -- Only the original producer-attested event in the independently verified slice counts.
        IF time_plan IS NOT NULL THEN
            observed_time:=observation->'eventTime';
            IF jsonb_typeof(observed_time) IS DISTINCT FROM 'object'
                OR NOT (observed_time ?& ARRAY['epochMillis','evidenceSliceSha256'])
                OR (observed_time-ARRAY['epochMillis','evidenceSliceSha256'])<>'{}'::jsonb
                OR jsonb_typeof(observed_time->'epochMillis') IS DISTINCT FROM 'number'
                OR observed_time->>'epochMillis' !~ '^-?[0-9]+$'
                OR jsonb_typeof(observed_time->'evidenceSliceSha256') IS DISTINCT FROM 'string'
                OR observed_time->>'evidenceSliceSha256' IS DISTINCT FROM original_member.slice_sha256 THEN
                RAISE EXCEPTION 'Producer-attested validator blocked original event time evidence'; END IF;
            IF (observed_time->>'epochMillis')::numeric<time_start
                OR (observed_time->>'epochMillis')::numeric>=time_stop THEN
                RAISE EXCEPTION 'Producer-attested validator blocked event outside frozen UTC horizon'; END IF;
            event_epoch:=(observed_time->>'epochMillis')::bigint;
            time_bucket:=((event_epoch-time_start)/time_width)::text;
            IF time_count<time_minimum THEN
                INSERT INTO training_dataset_paged_validator_coverage(tenant_id,catalog_name,schema_name,dataset_name,
                    version,kind,value) VALUES(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,
                    NEW.version,'time',time_bucket) ON CONFLICT DO NOTHING;
                IF FOUND THEN time_count:=time_count+1; END IF;
            END IF;
        END IF;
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
            dataset_media_proof_frame(CASE WHEN (policy#>'{validatorPlan,thresholds}') ? 'timeCoverage'
                THEN 'producer-attested-validator-time-v2' ELSE 'producer-attested-validator-v1' END)
            ||dataset_media_proof_frame(policy#>>'{validatorPlan,producerIdentitySha256}')
            ||dataset_media_proof_frame(policy#>>'{validatorPlan,validatorArtifactSha256}')
            ||(SELECT string_agg(dataset_media_proof_frame(policy->'validatorPlan'->'thresholds'->>k),
                ''::bytea ORDER BY ordinal) FROM unnest(ARRAY['minimumMemberRequiredPpm','minimumRequiredPpm',
                'maximumMemberMissingSensorPpm','maximumMissingSensorPpm','maximumClockDeviationNanos',
                'minimumCategories','minimumSources','minimumRegions','minimumScenes']) WITH ORDINALITY t(k,ordinal))
            ||CASE WHEN (policy#>'{validatorPlan,thresholds}') ? 'timeCoverage' THEN
                (SELECT string_agg(dataset_media_proof_frame((policy#>'{validatorPlan,thresholds,timeCoverage}')->>k),
                    ''::bytea ORDER BY ordinal) FROM unnest(ARRAY['windowStartEpochMillis','windowEndEpochMillis',
                    'bucketMillis','minimumBuckets']) WITH ORDINALITY t(k,ordinal))
                ELSE ''::bytea END
            ELSE ''::bytea END
        ||CASE WHEN policy ? 'similarityEvidence' THEN
            original_paged_similarity_review_frame(policy->'similarityEvidence','application-attested-paged-similarity-v1')
            ||dataset_media_proof_frame(policy#>>'{similarityEvidence,sourceBindingSha256}')
            ELSE ''::bytea END),'hex')
$$;


CREATE OR REPLACE FUNCTION original_paged_quality_decision(policy jsonb, lifecycle training_dataset_lifecycle,
    definition_hash text, root_hash text) RETURNS jsonb LANGUAGE plpgsql STABLE AS $$
DECLARE review jsonb:=policy->'similarityEvidence'; result jsonb;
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
    IF (policy#>'{validatorPlan,thresholds}') ? 'timeCoverage' AND (
        SELECT count(*) FROM training_dataset_paged_validator_coverage c
        WHERE (c.tenant_id,c.catalog_name,c.schema_name,c.dataset_name,c.version,c.kind)
            =(lifecycle.tenant_id,lifecycle.catalog_name,lifecycle.schema_name,lifecycle.dataset_name,
              lifecycle.version,'time'))<(policy#>>'{validatorPlan,thresholds,timeCoverage,minimumBuckets}')::integer THEN
        RAISE EXCEPTION 'Producer-attested validator blocked original aggregate UTC time coverage'; END IF;
    IF review IS NOT NULL AND (lifecycle.media_similarity_pages<>lifecycle.media_quality_proved_pages
        OR lifecycle.media_similarity_roster_sha256 IS NULL
        OR review->>'sourceBindingSha256' IS DISTINCT FROM encode(sha256(
            original_paged_similarity_review_frame(review,'dataset-paged-similarity-source-binding-v1')
            ||dataset_media_proof_frame(policy->>'memberCount')
            ||dataset_media_proof_frame(lifecycle.media_similarity_roster_sha256)),'hex')) THEN
        RAISE EXCEPTION 'External similarity evidence differs from complete verified retained slice bytes'; END IF;
    result:=jsonb_build_object('algorithm','dataset-media-exact-v2','definitionSha256',definition_hash,
        'proofRootSha256',root_hash,'policySha256',original_paged_quality_policy_sha256(policy),
        'allowedUses',(SELECT jsonb_agg(u ORDER BY u COLLATE "C") FROM jsonb_array_elements_text(policy->'allowedUses') t(u)),
        'splitCounts',jsonb_strip_nulls(jsonb_build_object('TRAIN',nullif(lifecycle.media_quality_train_count,0),
            'VALIDATION',nullif(lifecycle.media_quality_validation_count,0),'TEST',nullif(lifecycle.media_quality_test_count,0))),
        'sliceDigestsSha256',lifecycle.media_quality_slice_chain_sha256);
    IF review IS NOT NULL THEN result:=result||jsonb_build_object('similarityEvidence',review); END IF;
    RETURN result;
END $$;
