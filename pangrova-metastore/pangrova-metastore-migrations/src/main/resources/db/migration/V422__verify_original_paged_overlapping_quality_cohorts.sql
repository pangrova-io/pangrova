-- Typed overlapping cohorts are indexed summaries derived only from original exact slice receipts.
-- These are producer-attested review identities, never computed independent ANN proof.
CREATE TABLE training_dataset_paged_quality_cohorts (
    tenant_id varchar(255) NOT NULL,catalog_name varchar(255) NOT NULL,schema_name varchar(255) NOT NULL,
    dataset_name varchar(255) NOT NULL,version bigint NOT NULL,
    cohort_id text NOT NULL CHECK(octet_length(cohort_id) BETWEEN 1 AND 128),
    kind varchar(32) NOT NULL CHECK(kind IN ('DOCUMENT','EPISODE','DRIVE','REVIEWED_NEAR_DUPLICATE')),
    evidence_sha256 varchar(64) NOT NULL CHECK(evidence_sha256 ~ '^[a-f0-9]{64}$'),
    split varchar(16) NOT NULL CHECK(split IN ('TRAIN','VALIDATION','TEST')),
    member_count integer NOT NULL CHECK(member_count BETWEEN 1 AND 100000000),
    PRIMARY KEY(tenant_id,catalog_name,schema_name,dataset_name,version,cohort_id)
);
CREATE INDEX idx_dataset_paged_quality_incomplete_cohort ON training_dataset_paged_quality_cohorts
    (tenant_id,catalog_name,schema_name,dataset_name,version) WHERE member_count=1;

CREATE FUNCTION guard_original_paged_quality_cohort_summary() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' OR pg_trigger_depth()<>2 THEN
        RAISE EXCEPTION 'Original reviewed cohort is derived only from its exact quality page receipt';
    END IF;
    IF TG_OP='INSERT' AND NEW.member_count<>1 THEN
        RAISE EXCEPTION 'Original reviewed cohort requires its first exact member';
    END IF;
    IF TG_OP='UPDATE' AND ((to_jsonb(NEW)-'member_count') IS DISTINCT FROM (to_jsonb(OLD)-'member_count')
        OR NEW.member_count<>OLD.member_count+1) THEN
        RAISE EXCEPTION 'Original reviewed cohort identity or membership changed';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_original_paged_quality_cohort_summary BEFORE INSERT OR UPDATE OR DELETE
    ON training_dataset_paged_quality_cohorts FOR EACH ROW EXECUTE FUNCTION guard_original_paged_quality_cohort_summary();

CREATE FUNCTION advance_original_paged_quality_cohorts() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE member record;
BEGIN
    FOR member IN SELECT c.value->>'id' AS id,c.value->>'kind' AS kind,
            c.value->>'evidenceSha256' AS evidence,a.value->>'split' AS split
        FROM jsonb_array_elements(NEW.quality_wire::jsonb->'assignments') a(value)
        CROSS JOIN LATERAL jsonb_array_elements(a.value->'cohorts') c(value)
        ORDER BY (c.value->>'id') COLLATE "C"
    LOOP
        INSERT INTO training_dataset_paged_quality_cohorts AS original
            (tenant_id,catalog_name,schema_name,dataset_name,version,cohort_id,kind,evidence_sha256,split,member_count)
        VALUES (NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.dataset_name,NEW.version,
            member.id,member.kind,member.evidence,member.split,1)
        ON CONFLICT(tenant_id,catalog_name,schema_name,dataset_name,version,cohort_id)
        DO UPDATE SET member_count=original.member_count+1
        WHERE (original.kind,original.evidence_sha256,original.split)=(excluded.kind,excluded.evidence_sha256,excluded.split);
        IF NOT FOUND THEN RAISE EXCEPTION 'Frozen media quality blocked publication: CROSS_SPLIT_OR_CHANGED_COHORT'; END IF;
    END LOOP;
    RETURN NULL;
END $$;
CREATE TRIGGER advance_original_paged_quality_cohorts
    AFTER UPDATE OF quality_slice_page_sha256,quality_slice_chain_sha256
    ON training_dataset_external_media_pages FOR EACH ROW
    WHEN (OLD.quality_slice_page_sha256 IS NULL AND NEW.quality_slice_page_sha256 IS NOT NULL)
    EXECUTE FUNCTION advance_original_paged_quality_cohorts();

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
            OR (a.value-ARRAY['memberId','groupId','split','cohorts'])<>'{}'::jsonb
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
    RETURN jsonb_build_object('algorithm','dataset-media-exact-v2','definitionSha256',definition_hash,
        'proofRootSha256',root_hash,'policySha256',original_paged_quality_policy_sha256(policy),
        'allowedUses',(SELECT jsonb_agg(u ORDER BY u COLLATE "C") FROM jsonb_array_elements_text(policy->'allowedUses') t(u)),
        'splitCounts',jsonb_strip_nulls(jsonb_build_object('TRAIN',nullif(lifecycle.media_quality_train_count,0),
            'VALIDATION',nullif(lifecycle.media_quality_validation_count,0),'TEST',nullif(lifecycle.media_quality_test_count,0))),
        'sliceDigestsSha256',lifecycle.media_quality_slice_chain_sha256);
END $$;
