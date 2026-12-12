-- Two bounded physical slots per existing V259 frozen candidate, not a new visible snapshot authority.
-- Reuse the V183 one-shot reservation / original ACK / independent readback contract.
CREATE TABLE managed_source_mutation_outputs (
    fingerprint TEXT NOT NULL REFERENCES managed_source_schema_mutation_preparations(fingerprint),
    kind TEXT NOT NULL CHECK(kind IN ('MANIFEST','TRANSACTION')),
    relative_path TEXT NOT NULL CHECK(octet_length(relative_path) BETWEEN 1 AND 1024),
    provider TEXT NOT NULL CHECK(provider IN ('S3','OSS')),
    scope_sha256 TEXT NOT NULL CHECK(scope_sha256 ~ '^[0-9a-f]{64}$'),
    object_key TEXT NOT NULL CHECK(octet_length(object_key) BETWEEN 1 AND 1024),
    bytes BIGINT NOT NULL CHECK(bytes BETWEEN 1 AND 8388608),
    sha256 TEXT NOT NULL CHECK(sha256 ~ '^[0-9a-f]{64}$'),
    state TEXT NOT NULL DEFAULT 'RESERVED' CHECK(state IN ('RESERVED','STARTED','ACKNOWLEDGED','VERIFIED')),
    version_id TEXT CHECK(octet_length(version_id) BETWEEN 1 AND 1024 AND version_id<>'null'
                          AND version_id !~ '[[:cntrl:] ]'),
    PRIMARY KEY(fingerprint,kind),
    CHECK((state IN ('ACKNOWLEDGED','VERIFIED'))=(version_id IS NOT NULL))
);
CREATE UNIQUE INDEX managed_source_mutation_output_key
    ON managed_source_mutation_outputs(provider,scope_sha256,md5(object_key));
CREATE FUNCTION guard_managed_source_mutation_output() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
        m managed_source_schema_mutation_preparations%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Original mutation output is retained'; END IF;
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    SELECT * INTO m FROM managed_source_schema_mutation_preparations WHERE fingerprint=NEW.fingerprint;
    IF m.response_bytes IS NULL
        OR NEW.scope_sha256<>p.exact_revision_scope_sha256
        OR NEW.provider<>upper(split_part(p.dataset_uri,'://',1))
        OR NEW.object_key<>regexp_replace(p.dataset_uri,'^[a-z0-9]+://[^/]+/','')||'/'||NEW.relative_path
        OR (NEW.kind='MANIFEST' AND NEW.relative_path<>p.manifest_relative_path)
        OR (NEW.kind='TRANSACTION' AND NEW.relative_path<>
            '_transactions/'||p.base_version::text||'-'||m.transaction_uuid::text||'.txn') THEN
        RAISE EXCEPTION 'Mutation output must retain the original joined candidate identity';
    END IF;
    IF TG_OP='INSERT' THEN
        IF p.state<>'PREPARING' OR NEW.state<>'RESERVED' THEN
            RAISE EXCEPTION 'Original mutation output must be reserved before PUT';
        END IF;
    ELSIF (to_jsonb(NEW)-ARRAY['state','version_id'])
          IS DISTINCT FROM (to_jsonb(OLD)-ARRAY['state','version_id'])
        OR NOT ((OLD.state='RESERVED' AND NEW.state='STARTED' AND p.state='PREPARING')
            OR (OLD.state='STARTED' AND NEW.state='ACKNOWLEDGED')
            OR (OLD.state='ACKNOWLEDGED' AND NEW.state='VERIFIED' AND OLD.version_id=NEW.version_id)) THEN
        RAISE EXCEPTION 'Invalid original mutation output progress';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_managed_source_mutation_output_transition BEFORE INSERT OR UPDATE OR DELETE
    ON managed_source_mutation_outputs FOR EACH ROW EXECUTE FUNCTION guard_managed_source_mutation_output();
CREATE TRIGGER retain_managed_source_mutation_output_truncate BEFORE TRUNCATE
    ON managed_source_mutation_outputs FOR EACH STATEMENT EXECUTE FUNCTION retain_managed_source_schema_evolution_intent();

CREATE FUNCTION require_verified_schema_mutation_outputs() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state='ACCEPTED' AND OLD.state<>'ACCEPTED'
        AND EXISTS(SELECT 1 FROM managed_source_schema_mutation_preparations m WHERE m.fingerprint=NEW.fingerprint)
        AND (NOT EXISTS (
            SELECT 1 FROM managed_source_mutation_outputs o
            JOIN managed_source_exact_closure_receipts r
              ON r.fingerprint=o.fingerprint AND r.relative_path=o.relative_path
            WHERE o.fingerprint=NEW.fingerprint AND o.state='VERIFIED' AND o.kind='MANIFEST'
              AND (r.provider,r.scope_sha256,r.object_key,r.version_id,r.size_bytes,r.content_sha256)
                  = (o.provider,o.scope_sha256,o.object_key,o.version_id,o.bytes,o.sha256))
          OR NOT EXISTS (
            SELECT 1 FROM managed_source_mutation_outputs o
            JOIN managed_source_schema_mutation_preparations m USING(fingerprint)
            WHERE o.fingerprint=NEW.fingerprint AND o.state='VERIFIED' AND o.kind='TRANSACTION'
              AND (m.transaction_relative_path,m.transaction_provider,m.transaction_scope_sha256,
                   m.transaction_object_key,m.transaction_version_id,m.transaction_size,m.transaction_sha256)
                  = (o.relative_path,o.provider,o.scope_sha256,o.object_key,o.version_id,o.bytes,o.sha256))) THEN
        RAISE EXCEPTION 'Schema acceptance requires both original verified output reservations';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER require_verified_schema_mutation_outputs_before_accept BEFORE UPDATE
    ON managed_source_publications FOR EACH ROW EXECUTE FUNCTION require_verified_schema_mutation_outputs();
