-- The existing source mutation owns one bounded inline deletion observation.
-- Its independently read exact provider revisions and selected stable-ID
-- visibility are retained separately from the original producer response.
-- No public capability, new pointer, external deletion carrier, or GC is enabled.
ALTER TABLE managed_source_mutation_preparations
    ADD COLUMN row_observation_request BYTEA,
    ADD COLUMN row_observation_response BYTEA,
    ADD COLUMN row_observation_sha256 BYTEA,
    ADD COLUMN row_observed_data_count BIGINT,
    ADD COLUMN row_observed_data_sha256 TEXT,
    ADD CONSTRAINT managed_source_row_observation_complete CHECK (
        num_nonnulls(row_observation_request,row_observation_response,row_observation_sha256,
                     row_observed_data_count,row_observed_data_sha256)=0
        OR (num_nonnulls(row_observation_request,row_observation_response,row_observation_sha256,
                         row_observed_data_count,row_observed_data_sha256)=5
            AND octet_length(row_observation_request) BETWEEN 1 AND 16777216
            AND octet_length(row_observation_response) BETWEEN 1 AND 16777216
            AND octet_length(row_observation_sha256)=32
            AND row_observation_sha256=sha256(row_observation_response)
            AND row_observed_data_count BETWEEN 0 AND 256
            AND row_observed_data_sha256 ~ '^[a-f0-9]{64}$')
    );

CREATE OR REPLACE FUNCTION verify_managed_source_schema_mutation_preparation() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    p managed_source_publications%ROWTYPE;
    i managed_source_mutation_intents%ROWTYPE;
    issued managed_source_prepare_invocations%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Original source mutation evidence is immutable'; END IF;
    IF TG_OP='UPDATE' THEN
        IF (to_jsonb(NEW)-ARRAY['response_bytes','response_sha256','transaction_relative_path',
                'transaction_provider','transaction_scope_sha256','transaction_object_key','transaction_version_id',
                'transaction_size','transaction_sha256','row_observation_request','row_observation_response',
                'row_observation_sha256','row_observed_data_count','row_observed_data_sha256'])
              IS DISTINCT FROM
           (to_jsonb(OLD)-ARRAY['response_bytes','response_sha256','transaction_relative_path',
                'transaction_provider','transaction_scope_sha256','transaction_object_key','transaction_version_id',
                'transaction_size','transaction_sha256','row_observation_request','row_observation_response',
                'row_observation_sha256','row_observed_data_count','row_observed_data_sha256'])
           OR (OLD.response_bytes IS NOT NULL AND ROW(NEW.response_bytes,NEW.response_sha256)
                 IS DISTINCT FROM ROW(OLD.response_bytes,OLD.response_sha256))
           OR (OLD.row_observation_sha256 IS NOT NULL AND
                 ROW(NEW.row_observation_request,NEW.row_observation_response,NEW.row_observation_sha256,
                     NEW.row_observed_data_count,NEW.row_observed_data_sha256)
                 IS DISTINCT FROM ROW(OLD.row_observation_request,OLD.row_observation_response,
                     OLD.row_observation_sha256,OLD.row_observed_data_count,OLD.row_observed_data_sha256))
           OR (OLD.transaction_relative_path IS NOT NULL AND ROW(NEW.transaction_relative_path,NEW.transaction_provider,
                 NEW.transaction_scope_sha256,NEW.transaction_object_key,NEW.transaction_version_id,
                 NEW.transaction_size,NEW.transaction_sha256)
                 IS DISTINCT FROM ROW(OLD.transaction_relative_path,OLD.transaction_provider,
                 OLD.transaction_scope_sha256,OLD.transaction_object_key,OLD.transaction_version_id,
                 OLD.transaction_size,OLD.transaction_sha256)) THEN
            RAISE EXCEPTION 'Original source mutation evidence is immutable';
        END IF;
    END IF;
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    SELECT * INTO i FROM managed_source_mutation_intents WHERE execution_id=NEW.execution_id;
    SELECT * INTO issued FROM managed_source_prepare_invocations WHERE invocation_id=NEW.invocation_id FOR SHARE;
    IF p.execution_id IS DISTINCT FROM i.execution_id OR p.inherited_membership IS DISTINCT FROM i.base_membership_id
        OR p.catalog_name<>i.catalog_name OR p.catalog_incarnation<>i.catalog_incarnation
        OR p.catalog_revision<>i.catalog_revision OR p.tenant_id<>i.tenant_id OR p.table_id<>i.table_id
        OR p.dataset_uri<>i.dataset_uri OR p.generation<>i.generation OR p.base_revision<>i.base_revision
        OR p.base_version<>i.base_version OR p.published_version<>i.target_version
        OR p.exact_revision_scope_sha256 IS DISTINCT FROM i.base_revision_scope_sha256
        OR p.manifest_relative_path <> '_pangrova/prepared/'||p.fingerprint||'.manifest'
        OR NOT EXISTS (SELECT 1 FROM managed_source_exact_closure_intents c
            WHERE c.fingerprint=p.fingerprint AND c.base_membership=i.base_membership_id)
        OR issued.execution_id<>i.execution_id OR issued.fingerprint<>p.fingerprint OR issued.page_index<>0
        OR issued.after_path<>'' OR issued.request_sha256<>NEW.request_sha256 THEN
        RAISE EXCEPTION 'Source mutation requires the exact reserved source and original issued request';
    END IF;
    IF TG_OP='INSERT' AND (p.state<>'PREPARING' OR issued.state<>'ISSUED'
        OR NEW.response_bytes IS NOT NULL OR NEW.transaction_relative_path IS NOT NULL
        OR NEW.row_observation_sha256 IS NOT NULL) THEN
        RAISE EXCEPTION 'Source mutation issuance cannot contain later evidence';
    END IF;
    IF NEW.response_bytes IS NOT NULL AND
        (issued.state<>'DRAINED' OR issued.response_sha256 IS DISTINCT FROM NEW.response_sha256) THEN
        RAISE EXCEPTION 'Mutation response must match the original joined producer receipt';
    END IF;
    IF NEW.transaction_relative_path IS NOT NULL AND
        (NEW.transaction_scope_sha256<>p.exact_revision_scope_sha256
        OR NEW.transaction_provider<>upper(split_part(p.dataset_uri,'://',1))
        OR NEW.transaction_object_key<>regexp_replace(p.dataset_uri,'^[a-z0-9]+://[^/]+/','')
             ||'/'||NEW.transaction_relative_path) THEN
        RAISE EXCEPTION 'Source mutation transaction must retain its exact storage revision';
    END IF;
    IF NEW.row_observation_sha256 IS NOT NULL AND (
        i.operation<>'DELETE_ROWS' OR NEW.response_bytes IS NULL
        OR (SELECT count(*) FROM managed_source_mutation_outputs o
                WHERE o.fingerprint=p.fingerprint AND o.state='VERIFIED')<>2
        OR (OLD.row_observation_sha256 IS NULL AND p.state<>'PREPARING')
    ) THEN
        RAISE EXCEPTION 'Row mutation observation requires its original joined and verified candidate outputs';
    END IF;
    RETURN NEW;
END;
$$;


CREATE OR REPLACE FUNCTION require_managed_lance_blob_source_seal() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE s managed_lance_blob_stages%ROWTYPE;
        row_intent managed_source_mutation_intents%ROWTYPE;
        row_preparation managed_source_mutation_preparations%ROWTYPE;
BEGIN
    SELECT * INTO s FROM managed_lance_blob_stages WHERE fingerprint=NEW.fingerprint;
    IF NOT FOUND THEN
        SELECT i.* INTO row_intent FROM managed_source_mutation_intents i
          JOIN managed_source_mutation_preparations m USING(execution_id)
          WHERE m.fingerprint=NEW.fingerprint AND i.operation='DELETE_ROWS';
        IF FOUND THEN
            SELECT * INTO row_preparation FROM managed_source_mutation_preparations
                WHERE fingerprint=NEW.fingerprint;
            IF row_preparation.row_observation_sha256 IS NULL
                OR NEW.candidate_observation_sha256 IS DISTINCT FROM row_preparation.row_observation_sha256
                OR NEW.invocation_id<>row_preparation.invocation_id
                OR NEW.response_sha256 IS DISTINCT FROM row_preparation.response_sha256
                OR NEW.data_count IS DISTINCT FROM row_preparation.row_observed_data_count
                OR NEW.data_sha256 IS DISTINCT FROM row_preparation.row_observed_data_sha256
                OR EXISTS(SELECT 1 FROM managed_source_exact_closure_members m
                    WHERE m.fingerprint=NEW.fingerprint
                      AND NOT EXISTS(SELECT 1 FROM managed_source_exact_closure_members b
                        WHERE b.fingerprint=row_intent.base_membership_id
                          AND b.relative_path=m.relative_path AND b.receipt_fingerprint=m.receipt_fingerprint))
            THEN RAISE EXCEPTION 'Row mutation seal requires its original independently observed inherited members';
            END IF;
        ELSIF NEW.candidate_observation_sha256 IS NOT NULL THEN
            RAISE EXCEPTION 'Candidate observation belongs only to an enrolled mutation or Blob stage';
        END IF;
        RETURN NEW;
    END IF;
    -- V191 independently proves the DRAINED invocation, manifest size/hash
    -- and complete read seal. V289 additionally joins the actual Blob stage.
    IF s.retirement_bytes IS NULL OR s.candidate_observation_bytes IS NULL
        OR NEW.invocation_id<>s.invocation_id
        OR NEW.response_sha256 IS DISTINCT FROM sha256(s.retirement_bytes)
        OR NEW.candidate_observation_sha256 IS DISTINCT FROM sha256(s.candidate_observation_bytes)
        OR (SELECT count(*) FROM managed_lance_blob_stage_members m
            WHERE m.fingerprint=s.fingerprint AND m.state='VERIFIED')<>s.member_count
        OR (SELECT count(*) FROM managed_source_objects o WHERE o.fingerprint=s.fingerprint)<>s.member_count
        OR NEW.data_count<>s.member_count-2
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

CREATE OR REPLACE FUNCTION require_schema_mutation_adoption() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    m managed_source_mutation_preparations%ROWTYPE;
    i managed_source_mutation_intents%ROWTYPE;
BEGIN
    IF NEW.state<>'ACCEPTED' OR OLD.state='ACCEPTED' THEN RETURN NEW; END IF;
    SELECT * INTO m FROM managed_source_mutation_preparations WHERE fingerprint=NEW.fingerprint;
    IF NOT FOUND THEN
        IF EXISTS(SELECT 1 FROM managed_source_mutation_intents si
             WHERE si.execution_id=NEW.execution_id) THEN
            RAISE EXCEPTION 'Schema mutation lacks its original durable preparation';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO i FROM managed_source_mutation_intents WHERE execution_id=m.execution_id;
    IF m.transaction_relative_path IS NULL OR m.response_bytes IS NULL
        OR NEW.schema_sha256<>i.target_schema_sha256 OR NEW.payload<>i.target_payload
        OR NEW.row_count<>(CASE WHEN i.operation='DELETE_ROWS' THEN i.target_row_count ELSE i.row_count END)
        OR NEW.published_version<>i.target_version
        OR (i.operation='DELETE_ROWS' AND m.row_observation_sha256 IS NULL)
        OR NOT EXISTS(SELECT 1 FROM managed_source_exact_closure_seals s
            WHERE s.fingerprint=m.fingerprint AND s.invocation_id=m.invocation_id
                AND s.response_sha256=m.response_sha256
                AND s.candidate_observation_sha256 IS NOT DISTINCT FROM m.row_observation_sha256) THEN
        RAISE EXCEPTION 'Source mutation acceptance requires its exact joined candidate and adoption evidence';
    END IF;
    RETURN NEW;
END;
$$;
