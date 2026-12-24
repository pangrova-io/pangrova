-- Source-bound application-attested review only, not proof of ANN execution.
-- Store no external reports/models: the original owner incrementally hashes actual retained slices.
ALTER TABLE training_dataset_lifecycle
    ADD COLUMN media_similarity_pages integer NOT NULL DEFAULT 0,
    ADD COLUMN media_similarity_roster_sha256 varchar(64),
    ADD CONSTRAINT chk_original_paged_similarity_roster CHECK (
        media_similarity_pages BETWEEN 0 AND media_quality_proved_pages
        AND ((media_similarity_pages=0 AND media_similarity_roster_sha256 IS NULL)
            OR (media_similarity_pages>0 AND media_similarity_roster_sha256 IS NOT NULL
                AND media_similarity_roster_sha256 ~ '^[a-f0-9]{64}$')));

CREATE FUNCTION guard_original_paged_similarity_progress() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.media_similarity_pages<>0 OR NEW.media_similarity_roster_sha256 IS NOT NULL THEN
            RAISE EXCEPTION 'Original similarity roster cannot be manufactured'; END IF;
        RETURN NEW;
    END IF;
    IF pg_trigger_depth()<>2 OR NEW.media_similarity_pages<>OLD.media_similarity_pages+1
        OR NEW.media_similarity_roster_sha256 IS NULL THEN
        RAISE EXCEPTION 'Original similarity roster advances only from its exact verified page'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_original_paged_similarity_progress BEFORE INSERT OR UPDATE OF
    media_similarity_pages,media_similarity_roster_sha256
    ON training_dataset_lifecycle FOR EACH ROW EXECUTE FUNCTION guard_original_paged_similarity_progress();

CREATE FUNCTION advance_original_paged_similarity_roster() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE review jsonb; page_digest text; page_members integer; previous text; ordinal integer; roster bytea;
BEGIN
    SELECT v.definition_json#>'{external_media_quality,similarityEvidence}' INTO review
        FROM training_dataset_versions v
        WHERE (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
        =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    IF review IS NULL THEN RETURN NULL; END IF;
    SELECT l.media_similarity_roster_sha256,l.media_similarity_pages INTO STRICT previous,ordinal
        FROM training_dataset_lifecycle l WHERE (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
        =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version) FOR UPDATE;
    IF ordinal<>NEW.ordinal THEN RAISE EXCEPTION 'Original similarity roster lost its exact prior page'; END IF;
    SELECT count(*)::integer,string_agg(dataset_media_proof_frame(p.member_id)
            ||dataset_media_proof_frame(p.slice_sha256),''::bytea ORDER BY p.member_id COLLATE "C")
    INTO page_members,roster FROM training_dataset_paged_quality_members p
    WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version,p.ordinal)
        =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,NEW.ordinal);
    IF page_members<>jsonb_array_length(NEW.members) OR roster IS NULL THEN
        RAISE EXCEPTION 'Original similarity roster differs from exact retained slice evidence'; END IF;
    page_digest:=encode(sha256(dataset_media_proof_frame('dataset-paged-similarity-slice-page-v1')
        ||dataset_media_proof_frame(ordinal::text)||dataset_media_proof_frame(page_members::text)||roster),'hex');
    previous:=coalesce(previous,encode(sha256(dataset_media_proof_frame('dataset-paged-similarity-slice-seed-v1')),'hex'));
    UPDATE training_dataset_lifecycle SET media_similarity_pages=media_similarity_pages+1,
        media_similarity_roster_sha256=encode(sha256(dataset_media_proof_frame('dataset-paged-similarity-slice-chain-v1')
            ||dataset_media_proof_frame(previous)||dataset_media_proof_frame(page_digest)),'hex')
    WHERE (tenant_id,catalog_name,schema_name,dataset_name,version)
        =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version);
    RETURN NULL;
END $$;
CREATE TRIGGER advance_original_paged_similarity_roster
    AFTER UPDATE OF quality_slice_page_sha256,quality_slice_chain_sha256
    ON training_dataset_external_media_pages FOR EACH ROW
    WHEN (OLD.quality_slice_page_sha256 IS NULL AND NEW.quality_slice_page_sha256 IS NOT NULL)
    EXECUTE FUNCTION advance_original_paged_similarity_roster();

CREATE FUNCTION original_paged_similarity_review_frame(review jsonb, domain text) RETURNS bytea
LANGUAGE plpgsql IMMUTABLE STRICT AS $$
DECLARE modality_count integer;
BEGIN
    IF jsonb_typeof(review) IS DISTINCT FROM 'object'
        OR NOT (review ?& ARRAY['modelSha256','reportSha256','indexGeneration','metric','threshold','modalities','sourceBindingSha256'])
        OR (review-ARRAY['modelSha256','reportSha256','indexGeneration','metric','threshold','modalities','sourceBindingSha256'])<>'{}'::jsonb
        OR EXISTS(SELECT 1 FROM jsonb_each(review) f(key,value)
            WHERE f.key IN ('modelSha256','reportSha256','sourceBindingSha256','indexGeneration','metric')
                AND jsonb_typeof(f.value) IS DISTINCT FROM 'string')
        OR coalesce(review->>'modelSha256','') !~ '^[a-f0-9]{64}$'
        OR coalesce(review->>'reportSha256','') !~ '^[a-f0-9]{64}$'
        OR coalesce(review->>'sourceBindingSha256','') !~ '^[a-f0-9]{64}$'
        OR coalesce(review->>'indexGeneration','') !~ '^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$'
        OR jsonb_typeof(review->'threshold') IS DISTINCT FROM 'number'
        OR review->>'threshold' !~ '^[0-9]+$'
        OR coalesce(review->>'metric','') NOT IN ('HAMMING_64','COSINE_DISTANCE_PPM')
        OR (review->>'threshold')::numeric>(CASE WHEN review->>'metric'='HAMMING_64' THEN 64 ELSE 2000000 END)
        OR jsonb_typeof(review->'modalities') IS DISTINCT FROM 'array' THEN
        RAISE EXCEPTION 'Invalid immutable application-attested paged similarity review'; END IF;
    modality_count:=jsonb_array_length(review->'modalities');
    IF modality_count NOT BETWEEN 1 AND 5 OR
        EXISTS(SELECT 1 FROM jsonb_array_elements(review->'modalities') m(value)
            WHERE jsonb_typeof(m.value)<>'string' OR m.value#>>'{}' NOT IN ('TEXT','IMAGE','AUDIO','VIDEO','POINT_CLOUD'))
        OR modality_count<>(SELECT count(DISTINCT value) FROM jsonb_array_elements_text(review->'modalities'))
        OR review->'modalities' IS DISTINCT FROM (SELECT jsonb_agg(value ORDER BY value COLLATE "C")
            FROM jsonb_array_elements_text(review->'modalities'))
        OR (review->>'metric'='HAMMING_64' AND review->'modalities'<>'["IMAGE"]'::jsonb) THEN
        RAISE EXCEPTION 'Invalid immutable application-attested similarity modalities'; END IF;
    RETURN dataset_media_proof_frame(domain)
        ||dataset_media_proof_frame(review->>'modelSha256')||dataset_media_proof_frame(review->>'reportSha256')
        ||dataset_media_proof_frame(review->>'indexGeneration')||dataset_media_proof_frame(review->>'metric')
        ||dataset_media_proof_frame(review->>'threshold')||dataset_media_proof_frame(modality_count::text)
        ||(SELECT string_agg(dataset_media_proof_frame(value),''::bytea ORDER BY value COLLATE "C")
            FROM jsonb_array_elements_text(review->'modalities'));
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
