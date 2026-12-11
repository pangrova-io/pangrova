-- Keep the original V269/V281/V286/V289 Blob lifecycle and V191 owner.
-- A positive append is admitted only from an accepted original observed
-- Blob parent. All prior DATA/MEDIA remain exact inherited receipt references.
-- No new table, state, owner, or historical backfill.
CREATE FUNCTION require_managed_lance_blob_parent(p managed_source_publications) RETURNS BIGINT
    LANGUAGE plpgsql AS $$
DECLARE member_count BIGINT;
BEGIN
    IF p.base_version=0 AND p.inherited_membership IS NULL THEN RETURN 0; END IF;
    IF p.base_version<=0 OR p.inherited_membership IS NULL THEN
        RAISE EXCEPTION 'Blob APPEND requires its original accepted parent';
    END IF;
    SELECT s.data_count INTO member_count FROM managed_source_publications b
        JOIN managed_lance_blob_stages stage USING(fingerprint)
        JOIN managed_source_exact_closure_seals s USING(fingerprint)
        JOIN managed_source_exact_closure_intents i USING(fingerprint)
        WHERE b.fingerprint=p.inherited_membership AND b.state='ACCEPTED'
            AND b.catalog_name=p.catalog_name AND b.catalog_incarnation=p.catalog_incarnation
            AND b.tenant_id=p.tenant_id AND b.table_id=p.table_id AND b.generation=p.generation
            AND b.dataset_uri=p.dataset_uri AND starts_with(b.dataset_uri,'s3://')
            AND b.published_version=p.base_version
            AND b.schema_sha256=p.schema_sha256 AND i.scope_sha256=p.exact_revision_scope_sha256
            AND b.row_count BETWEEN 1 AND 4095 AND s.data_count BETWEEN 1 AND 255
            AND stage.retirement_bytes IS NOT NULL AND stage.candidate_observation_bytes IS NOT NULL
            AND s.invocation_id=stage.invocation_id
            AND s.response_sha256=sha256(stage.retirement_bytes)
            AND s.candidate_observation_sha256=sha256(stage.candidate_observation_bytes)
            AND (SELECT count(*) FROM managed_lance_blob_stage_members m
                WHERE m.fingerprint=b.fingerprint AND m.state='VERIFIED')=stage.member_count;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Blob APPEND requires the original complete V289 evidence';
    END IF;
    RETURN member_count;
END;
$$;

CREATE OR REPLACE FUNCTION guard_managed_lance_blob_stage() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Original managed Blob stage is retained'; END IF;
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    PERFORM require_managed_lance_blob_parent(p);
    IF TG_OP='UPDATE' AND OLD.retirement_bytes IS NOT NULL THEN
        -- Candidate observation follows the real V281 DRAINED receipt. It
        -- adds one immutable joined read result to the same original stage.
        IF p.state<>'PREPARING'
            OR OLD.candidate_observation_bytes IS NOT NULL OR NEW.candidate_observation_bytes IS NULL
            OR NEW.candidate_selection_sha256 IS NULL OR NEW.candidate_observer_endpoint IS NULL
            OR (to_jsonb(OLD)-ARRAY['candidate_observation_bytes','candidate_selection_sha256',
                                    'candidate_observer_endpoint'])
                IS DISTINCT FROM
               (to_jsonb(NEW)-ARRAY['candidate_observation_bytes','candidate_selection_sha256',
                                    'candidate_observer_endpoint'])
            OR NOT EXISTS (SELECT 1 FROM managed_source_prepare_invocations i
                WHERE i.invocation_id=NEW.invocation_id AND i.fingerprint=p.fingerprint
                    AND i.execution_id=p.execution_id AND i.state='DRAINED'
                    AND i.response_sha256=sha256(OLD.retirement_bytes))
            OR (SELECT count(*) FROM managed_lance_blob_stage_members m
                WHERE m.fingerprint=NEW.fingerprint AND m.state='VERIFIED')<>OLD.member_count THEN
            RAISE EXCEPTION 'Blob candidate observation requires its original verified retired stage';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.candidate_observation_bytes IS NOT NULL OR NEW.candidate_selection_sha256 IS NOT NULL
        OR NEW.candidate_observer_endpoint IS NOT NULL THEN
        RAISE EXCEPTION 'Blob candidate observation requires the original retirement first';
    END IF;
    IF p.state<>'PREPARING'
        OR NOT EXISTS(SELECT 1 FROM managed_source_prepare_invocations i
            WHERE i.invocation_id=NEW.invocation_id AND i.fingerprint=p.fingerprint
                AND i.execution_id=p.execution_id AND i.page_index=0 AND i.after_path=''
                AND i.state='ISSUED') THEN
        RAISE EXCEPTION 'Blob stage requires its original managed write issuance';
    END IF;
    IF TG_OP='INSERT' THEN
        IF NEW.inventory_bytes IS NOT NULL OR NEW.retirement_bytes IS NOT NULL OR EXISTS (
            SELECT 1 FROM managed_source_prepare_invocations i
            WHERE i.fingerprint=NEW.fingerprint AND i.invocation_id<>NEW.invocation_id)
            OR EXISTS (SELECT 1 FROM managed_source_objects o WHERE o.fingerprint=NEW.fingerprint)
            THEN RAISE EXCEPTION 'Blob stage requires the original pre-output managed write'; END IF;
    ELSIF OLD.inventory_bytes IS NULL THEN
        IF NEW.inventory_bytes IS NULL OR NEW.retirement_bytes IS NOT NULL
            OR (to_jsonb(OLD)-ARRAY['inventory_bytes','member_count'])
                IS DISTINCT FROM (to_jsonb(NEW)-ARRAY['inventory_bytes','member_count']) THEN
            RAISE EXCEPTION 'Original managed Blob inventory is immutable';
        END IF;
    ELSE
        IF OLD.retirement_bytes IS NOT NULL OR NEW.retirement_bytes IS NULL
            OR (to_jsonb(OLD)-'retirement_bytes') IS DISTINCT FROM (to_jsonb(NEW)-'retirement_bytes')
            OR (SELECT count(*) FROM managed_lance_blob_stage_members m
                WHERE m.fingerprint=NEW.fingerprint AND m.state='VERIFIED')<>OLD.member_count THEN
            RAISE EXCEPTION 'Blob retirement requires every original verified member';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION guard_managed_lance_blob_member() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
        s managed_lance_blob_stages%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Original managed Blob member is retained'; END IF;
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    PERFORM require_managed_lance_blob_parent(p);
    SELECT * INTO s FROM managed_lance_blob_stages WHERE fingerprint=NEW.fingerprint;
    IF s.inventory_bytes IS NULL OR NEW.ordinal>=s.member_count
        OR NEW.scope_sha256<>p.exact_revision_scope_sha256
        OR NEW.provider<>upper(split_part(p.dataset_uri,'://',1))
        OR NEW.object_key<>regexp_replace(p.dataset_uri,'^[a-z0-9]+://[^/]+/','')||'/'||NEW.relative_path
        OR (NEW.role='MANIFEST' AND NEW.relative_path<>p.manifest_relative_path)
        OR (NEW.role='TRANSACTION' AND NEW.relative_path<>'_transactions/'||p.base_version::text||'-'||s.transaction_uuid::text||'.txn')
        OR (NEW.role='DATA' AND NOT starts_with(NEW.relative_path,'data/'))
        OR (NEW.role='MEDIA' AND NOT starts_with(NEW.relative_path,'_blobs/'))
        OR EXISTS (SELECT 1 FROM managed_source_exact_closure_members m
            WHERE m.fingerprint=p.inherited_membership AND m.relative_path=NEW.relative_path) THEN
        RAISE EXCEPTION 'Blob member must belong to the original sealed inventory';
    END IF;
    IF TG_OP='INSERT' THEN
        IF p.state<>'PREPARING' OR NEW.state<>'RESERVED' THEN
            RAISE EXCEPTION 'Blob member must be reserved before PUT';
        END IF;
    ELSIF (to_jsonb(OLD)-ARRAY['state','version_id']) IS DISTINCT FROM
            (to_jsonb(NEW)-ARRAY['state','version_id'])
        OR NOT ((OLD.state='RESERVED' AND NEW.state='STARTED' AND p.state='PREPARING')
            OR (OLD.state='STARTED' AND NEW.state='ACKNOWLEDGED')
            OR (OLD.state='ACKNOWLEDGED' AND NEW.state='VERIFIED' AND OLD.version_id=NEW.version_id)) THEN
        RAISE EXCEPTION 'Invalid original Blob member progress';
    END IF;
    RETURN NEW;
END;
$$;
CREATE OR REPLACE FUNCTION require_managed_lance_blob_source_seal() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE s managed_lance_blob_stages%ROWTYPE;
        p managed_source_publications%ROWTYPE;
        inherited_count BIGINT;
BEGIN
    SELECT * INTO s FROM managed_lance_blob_stages WHERE fingerprint=NEW.fingerprint;
    IF NOT FOUND THEN
        IF NEW.candidate_observation_sha256 IS NOT NULL THEN
            RAISE EXCEPTION 'Candidate observation belongs only to the original managed Blob stage';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    inherited_count := require_managed_lance_blob_parent(p);
    -- V191 independently proves the DRAINED invocation, manifest size/hash
    -- and complete read seal. V289 additionally joins the actual Blob stage.
    IF s.retirement_bytes IS NULL OR s.candidate_observation_bytes IS NULL
        OR NEW.invocation_id<>s.invocation_id
        OR NEW.response_sha256 IS DISTINCT FROM sha256(s.retirement_bytes)
        OR NEW.candidate_observation_sha256 IS DISTINCT FROM sha256(s.candidate_observation_bytes)
        OR (SELECT count(*) FROM managed_lance_blob_stage_members m
            WHERE m.fingerprint=s.fingerprint AND m.state='VERIFIED')<>s.member_count
        OR (SELECT count(*) FROM managed_source_objects o WHERE o.fingerprint=s.fingerprint)<>s.member_count
        OR NEW.data_count<>s.member_count-2+inherited_count OR NEW.data_count>256
        OR (SELECT coalesce(sum(r.size_bytes),0) FROM managed_source_exact_closure_members m
            JOIN managed_source_exact_closure_receipts r
                ON r.fingerprint=m.receipt_fingerprint AND r.relative_path=m.relative_path
            WHERE m.fingerprint=p.fingerprint)>268435456
        OR (p.base_version>0 AND (p.row_count>4096 OR p.row_count <=
            (SELECT b.row_count FROM managed_source_publications b WHERE b.fingerprint=p.inherited_membership)))
        OR EXISTS (SELECT 1 FROM managed_source_exact_closure_members prior_member
            LEFT JOIN managed_source_exact_closure_members actual
                ON actual.fingerprint=p.fingerprint AND actual.relative_path=prior_member.relative_path
            WHERE prior_member.fingerprint=p.inherited_membership
                AND actual.receipt_fingerprint IS DISTINCT FROM prior_member.receipt_fingerprint)
        OR EXISTS (SELECT 1 FROM managed_lance_blob_stage_members m
            LEFT JOIN managed_source_objects o USING(fingerprint,relative_path)
            WHERE m.fingerprint=s.fingerprint AND (o.relative_path IS NULL
                OR o.purpose<>'SOURCE' OR o.size_bytes<>m.bytes))
        OR EXISTS (SELECT 1 FROM managed_lance_blob_stage_members m
            LEFT JOIN managed_source_exact_closure_receipts r USING(fingerprint,relative_path)
            WHERE m.fingerprint=s.fingerprint AND m.role<>'TRANSACTION'
                AND (r.relative_path IS NULL OR r.provider<>m.provider OR r.scope_sha256<>m.scope_sha256
                    OR r.object_key<>m.object_key OR r.version_id<>m.version_id
                    OR r.size_bytes<>m.bytes OR r.content_sha256<>m.sha256))
        OR EXISTS (SELECT 1 FROM managed_lance_blob_stage_members m
            LEFT JOIN managed_source_exact_closure_members r USING(fingerprint,relative_path)
            WHERE m.fingerprint=s.fingerprint AND m.role IN ('DATA','MEDIA')
                AND (r.relative_path IS NULL OR r.receipt_fingerprint<>s.fingerprint))
    THEN
        RAISE EXCEPTION 'Managed Blob source seal requires the original retired and observed exact cohort';
    END IF;
    RETURN NEW;
END;
$$;
