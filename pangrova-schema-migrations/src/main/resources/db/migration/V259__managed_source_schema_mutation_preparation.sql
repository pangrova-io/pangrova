-- Private exact metadata-only SDK mutation. The existing source publication,
-- object inventory, closure seal and visible head remain the sole authorities.
-- This row retains the immutable request and actual joined response, not a new
-- current-version pointer. Unconfirmed SDK work never receives a second issuance.
CREATE TABLE managed_source_schema_mutation_preparations (
    execution_id TEXT PRIMARY KEY REFERENCES managed_source_schema_evolution_intents(execution_id),
    fingerprint TEXT NOT NULL UNIQUE REFERENCES managed_source_publications(fingerprint),
    invocation_id TEXT NOT NULL UNIQUE REFERENCES managed_source_prepare_invocations(invocation_id),
    principal TEXT NOT NULL CHECK(length(principal) BETWEEN 1 AND 1024 AND btrim(principal)<>''),
    authorization_scope BYTEA NOT NULL CHECK(octet_length(authorization_scope) BETWEEN 1 AND 4194304),
    request_bytes BYTEA NOT NULL CHECK(octet_length(request_bytes) BETWEEN 1 AND 8388608),
    request_sha256 BYTEA NOT NULL CHECK(octet_length(request_sha256)=32 AND request_sha256=sha256(request_bytes)),
    transaction_uuid UUID NOT NULL,
    timestamp_epoch_nanos BIGINT NOT NULL CHECK(timestamp_epoch_nanos>0),
    response_bytes BYTEA CHECK(octet_length(response_bytes) BETWEEN 1 AND 16777216),
    response_sha256 BYTEA CHECK(octet_length(response_sha256)=32),
    transaction_relative_path TEXT,
    transaction_provider TEXT,
    transaction_scope_sha256 TEXT,
    transaction_object_key TEXT,
    transaction_version_id TEXT,
    transaction_size BIGINT,
    transaction_sha256 TEXT,
    CHECK((response_bytes IS NULL AND response_sha256 IS NULL) OR
          (response_bytes IS NOT NULL AND response_sha256=sha256(response_bytes))),
    CHECK(num_nonnulls(transaction_relative_path,transaction_provider,transaction_scope_sha256,
                      transaction_object_key,transaction_version_id,transaction_size,transaction_sha256)=0 OR
          (num_nonnulls(transaction_relative_path,transaction_provider,transaction_scope_sha256,
                       transaction_object_key,transaction_version_id,transaction_size,transaction_sha256)=7
           AND response_bytes IS NOT NULL AND starts_with(transaction_relative_path,'_transactions/')
           AND transaction_provider IN ('S3','OSS') AND transaction_scope_sha256 ~ '^[a-f0-9]{64}$'
           AND octet_length(transaction_object_key) BETWEEN 1 AND 1024
           AND octet_length(transaction_version_id) BETWEEN 1 AND 1024
           AND transaction_version_id<>'null' AND transaction_version_id !~ '[[:cntrl:] ]'
           AND transaction_size BETWEEN 1 AND 8388608 AND transaction_sha256 ~ '^[a-f0-9]{64}$'))
);

CREATE FUNCTION verify_managed_source_schema_mutation_preparation() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    p managed_source_publications%ROWTYPE;
    i managed_source_schema_evolution_intents%ROWTYPE;
    issued managed_source_prepare_invocations%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Original schema mutation evidence is immutable'; END IF;
    IF TG_OP='UPDATE' THEN
        IF (to_jsonb(NEW)-ARRAY['response_bytes','response_sha256','transaction_relative_path',
                'transaction_provider','transaction_scope_sha256','transaction_object_key','transaction_version_id',
                'transaction_size','transaction_sha256'])
              IS DISTINCT FROM
           (to_jsonb(OLD)-ARRAY['response_bytes','response_sha256','transaction_relative_path',
                'transaction_provider','transaction_scope_sha256','transaction_object_key','transaction_version_id',
                'transaction_size','transaction_sha256'])
           OR (OLD.response_bytes IS NOT NULL AND ROW(NEW.response_bytes,NEW.response_sha256)
                 IS DISTINCT FROM ROW(OLD.response_bytes,OLD.response_sha256))
           OR (OLD.transaction_relative_path IS NOT NULL AND ROW(NEW.transaction_relative_path,NEW.transaction_provider,
                 NEW.transaction_scope_sha256,NEW.transaction_object_key,NEW.transaction_version_id,
                 NEW.transaction_size,NEW.transaction_sha256)
                 IS DISTINCT FROM ROW(OLD.transaction_relative_path,OLD.transaction_provider,
                 OLD.transaction_scope_sha256,OLD.transaction_object_key,OLD.transaction_version_id,
                 OLD.transaction_size,OLD.transaction_sha256)) THEN
            RAISE EXCEPTION 'Original schema mutation evidence is immutable';
        END IF;
    END IF;
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    SELECT * INTO i FROM managed_source_schema_evolution_intents WHERE execution_id=NEW.execution_id;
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
        RAISE EXCEPTION 'Schema mutation requires the exact reserved source and original issued request';
    END IF;
    IF TG_OP='INSERT' AND (p.state<>'PREPARING' OR issued.state<>'ISSUED'
        OR NEW.response_bytes IS NOT NULL OR NEW.transaction_relative_path IS NOT NULL) THEN
        RAISE EXCEPTION 'Schema mutation issuance cannot contain later evidence';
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
        RAISE EXCEPTION 'Schema mutation transaction must retain its exact storage revision';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER verify_schema_mutation_preparation BEFORE INSERT OR UPDATE OR DELETE
    ON managed_source_schema_mutation_preparations FOR EACH ROW
    EXECUTE FUNCTION verify_managed_source_schema_mutation_preparation();
CREATE TRIGGER retain_schema_mutation_preparation_truncate BEFORE TRUNCATE
    ON managed_source_schema_mutation_preparations FOR EACH STATEMENT
    EXECUTE FUNCTION retain_managed_source_schema_evolution_intent();

-- A mutation candidate cannot be accepted by the ordinary writer before the
-- exact SDK bytes, stable schema proof and transaction object are recorded.
CREATE FUNCTION require_schema_mutation_adoption() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    m managed_source_schema_mutation_preparations%ROWTYPE;
    i managed_source_schema_evolution_intents%ROWTYPE;
BEGIN
    IF NEW.state<>'ACCEPTED' OR OLD.state='ACCEPTED' THEN RETURN NEW; END IF;
    SELECT * INTO m FROM managed_source_schema_mutation_preparations WHERE fingerprint=NEW.fingerprint;
    IF NOT FOUND THEN
        IF EXISTS(SELECT 1 FROM managed_source_schema_evolution_intents si
             WHERE si.execution_id=NEW.execution_id) THEN
            RAISE EXCEPTION 'Schema mutation lacks its original durable preparation';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO i FROM managed_source_schema_evolution_intents WHERE execution_id=m.execution_id;
    IF m.transaction_relative_path IS NULL OR m.response_bytes IS NULL
        OR NEW.schema_sha256<>i.target_schema_sha256 OR NEW.payload<>i.target_payload
        OR NEW.row_count<>i.row_count OR NEW.published_version<>i.target_version
        OR NOT EXISTS(SELECT 1 FROM managed_source_exact_closure_seals s
            WHERE s.fingerprint=m.fingerprint AND s.invocation_id=m.invocation_id
                AND s.response_sha256=m.response_sha256) THEN
        RAISE EXCEPTION 'Schema mutation acceptance requires its exact joined candidate and adoption evidence';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER require_schema_mutation_adoption_before_accept BEFORE UPDATE ON managed_source_publications
    FOR EACH ROW EXECUTE FUNCTION require_schema_mutation_adoption();
