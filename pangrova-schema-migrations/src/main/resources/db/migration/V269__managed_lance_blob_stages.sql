-- One original, bounded SDK lease per existing managed source CREATE. Never backfill
-- earlier publications or reuse the Iceberg / schema mutation physical output owner.
CREATE TABLE managed_lance_blob_stages (
    fingerprint TEXT PRIMARY KEY REFERENCES managed_source_exact_closure_intents(fingerprint),
    invocation_id TEXT NOT NULL UNIQUE REFERENCES managed_source_prepare_invocations(invocation_id),
    transaction_uuid UUID NOT NULL,
    timestamp_nanos BIGINT NOT NULL CHECK(timestamp_nanos>0),
    stage_bytes BIGINT NOT NULL CHECK(stage_bytes BETWEEN 1 AND 268435456),
    metadata_bytes BIGINT NOT NULL CHECK(metadata_bytes BETWEEN 65536 AND 8388608),
    inventory_bytes BYTEA CHECK(octet_length(inventory_bytes) BETWEEN 1 AND 307200),
    member_count INTEGER CHECK(member_count BETWEEN 3 AND 258),
    CHECK((inventory_bytes IS NULL)=(member_count IS NULL))
);
CREATE TABLE managed_lance_blob_stage_members (
    fingerprint TEXT NOT NULL REFERENCES managed_lance_blob_stages(fingerprint),
    ordinal INTEGER NOT NULL CHECK(ordinal BETWEEN 0 AND 257),
    role TEXT NOT NULL CHECK(role IN ('MANIFEST','TRANSACTION','DATA','MEDIA')),
    relative_path TEXT NOT NULL CHECK(octet_length(relative_path) BETWEEN 1 AND 1024),
    provider TEXT NOT NULL CHECK(provider IN ('S3','OSS')),
    scope_sha256 TEXT NOT NULL CHECK(scope_sha256 ~ '^[0-9a-f]{64}$'),
    object_key TEXT NOT NULL CHECK(octet_length(object_key) BETWEEN 1 AND 1024),
    bytes BIGINT NOT NULL CHECK(bytes BETWEEN 1 AND 67108864),
    sha256 TEXT NOT NULL CHECK(sha256 ~ '^[0-9a-f]{64}$'),
    state TEXT NOT NULL DEFAULT 'RESERVED' CHECK(state IN ('RESERVED','STARTED','ACKNOWLEDGED','VERIFIED')),
    version_id TEXT CHECK(octet_length(version_id) BETWEEN 1 AND 1024 AND version_id<>'null'
                          AND version_id !~ '[[:cntrl:] ]'),
    PRIMARY KEY(fingerprint,ordinal),
    UNIQUE(fingerprint,relative_path),
    UNIQUE(provider,scope_sha256,object_key),
    CHECK((state IN ('ACKNOWLEDGED','VERIFIED'))=(version_id IS NOT NULL))
);
CREATE FUNCTION guard_managed_lance_blob_stage() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Original managed Blob stage is retained'; END IF;
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    IF p.state<>'PREPARING' OR p.base_version<>0 OR p.inherited_membership IS NOT NULL
        OR NOT EXISTS(SELECT 1 FROM managed_source_prepare_invocations i
            WHERE i.invocation_id=NEW.invocation_id AND i.fingerprint=p.fingerprint
                AND i.execution_id=p.execution_id AND i.page_index=0 AND i.after_path=''
                AND i.state='ISSUED') THEN
        RAISE EXCEPTION 'Blob stage requires its original managed CREATE issuance';
    END IF;
    IF TG_OP='INSERT' THEN
        IF NEW.inventory_bytes IS NOT NULL OR EXISTS (
            SELECT 1 FROM managed_source_prepare_invocations i
            WHERE i.fingerprint=NEW.fingerprint AND i.invocation_id<>NEW.invocation_id)
            OR EXISTS (SELECT 1 FROM managed_source_objects o WHERE o.fingerprint=NEW.fingerprint)
            THEN RAISE EXCEPTION 'Blob stage requires the original pre-output managed CREATE'; END IF;
    ELSIF OLD.inventory_bytes IS NOT NULL OR NEW.inventory_bytes IS NULL
        OR (to_jsonb(OLD)-ARRAY['inventory_bytes','member_count'])
            IS DISTINCT FROM (to_jsonb(NEW)-ARRAY['inventory_bytes','member_count']) THEN
        RAISE EXCEPTION 'Original managed Blob inventory is immutable';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER managed_lance_blob_stage_transition BEFORE INSERT OR UPDATE OR DELETE
    ON managed_lance_blob_stages FOR EACH ROW EXECUTE FUNCTION guard_managed_lance_blob_stage();

CREATE FUNCTION guard_managed_lance_blob_member() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p managed_source_publications%ROWTYPE;
        s managed_lance_blob_stages%ROWTYPE;
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Original managed Blob member is retained'; END IF;
    SELECT * INTO p FROM managed_source_publications WHERE fingerprint=NEW.fingerprint FOR UPDATE;
    SELECT * INTO s FROM managed_lance_blob_stages WHERE fingerprint=NEW.fingerprint;
    IF s.inventory_bytes IS NULL OR NEW.ordinal>=s.member_count
        OR NEW.scope_sha256<>p.exact_revision_scope_sha256
        OR NEW.provider<>upper(split_part(p.dataset_uri,'://',1))
        OR NEW.object_key<>regexp_replace(p.dataset_uri,'^[a-z0-9]+://[^/]+/','')||'/'||NEW.relative_path
        OR (NEW.role='MANIFEST' AND NEW.relative_path<>p.manifest_relative_path)
        OR (NEW.role='TRANSACTION' AND NEW.relative_path<>'_transactions/0-'||s.transaction_uuid::text||'.txn')
        OR (NEW.role='DATA' AND NOT starts_with(NEW.relative_path,'data/'))
        OR (NEW.role='MEDIA' AND NOT starts_with(NEW.relative_path,'_blobs/')) THEN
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
CREATE TRIGGER managed_lance_blob_member_transition BEFORE INSERT OR UPDATE OR DELETE
    ON managed_lance_blob_stage_members FOR EACH ROW EXECUTE FUNCTION guard_managed_lance_blob_member();
CREATE TRIGGER retain_managed_lance_blob_stage_truncate BEFORE TRUNCATE
    ON managed_lance_blob_stages FOR EACH STATEMENT EXECUTE FUNCTION retain_managed_source_exact_closure_evidence();
CREATE TRIGGER retain_managed_lance_blob_member_truncate BEFORE TRUNCATE
    ON managed_lance_blob_stage_members FOR EACH STATEMENT EXECUTE FUNCTION retain_managed_source_exact_closure_evidence();

-- The observed inventory is not a drain receipt for the live SDK lease. Until the actual
-- Worker retirement / publication protocol is integrated, retain all possible
-- stage outputs and do not activate any acceptance or cleanup path.
CREATE FUNCTION hold_managed_lance_blob_stage() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state='ACCEPTED' AND OLD.state<>'ACCEPTED' AND EXISTS(
        SELECT 1 FROM managed_lance_blob_stages WHERE fingerprint=NEW.fingerprint) THEN
        RAISE EXCEPTION 'Blob stage requires its complete publication and retirement protocol';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER hold_managed_lance_blob_stage_before_accept BEFORE UPDATE ON managed_source_publications
    FOR EACH ROW EXECUTE FUNCTION hold_managed_lance_blob_stage();

-- The legacy prepare ACK joins a bounded finished RPC, not the retained Blob
-- SDK lease. Keep this original invocation ISSUED pending its retirement proof.
CREATE FUNCTION hold_managed_lance_blob_invocation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.state='ISSUED' AND NEW.state='DRAINED' AND EXISTS (
        SELECT 1 FROM managed_lance_blob_stages WHERE invocation_id=NEW.invocation_id) THEN
        RAISE EXCEPTION 'Blob stage requires its original SDK retirement proof';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER hold_managed_lance_blob_invocation_before_ack BEFORE UPDATE ON managed_source_prepare_invocations
    FOR EACH ROW EXECUTE FUNCTION hold_managed_lance_blob_invocation();
