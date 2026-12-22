-- Exact PUT receipts outlive WRITING -> mapping transfer. Only a confirmed owner retirement
-- releases the descriptor reference. A terminal row fences reuse of the physical path.
CREATE TABLE scalar_index_object_revisions (
    artifact_digest CHAR(64) PRIMARY KEY,
    artifact_path VARCHAR(2048) NOT NULL,
    index_id VARCHAR(255) NOT NULL,
    descriptor_ref VARCHAR(255) REFERENCES index_descriptors(index_id) ON DELETE RESTRICT,
    generation INT NOT NULL CHECK (generation>=0),
    attempt_owner VARCHAR(255) NOT NULL,
    data_file_path VARCHAR(2048) NOT NULL,
    tenant_id VARCHAR(255) NOT NULL,
    catalog_name VARCHAR(255) NOT NULL,
    schema_name VARCHAR(255) NOT NULL,
    table_name VARCHAR(255) NOT NULL,
    catalog_incarnation VARCHAR(255) NOT NULL CHECK (btrim(catalog_incarnation)<>''),
    catalog_revision BIGINT NOT NULL CHECK (catalog_revision>0),
    provider TEXT NOT NULL CHECK (provider IN ('S3','OSS')),
    scope_sha256 VARCHAR(64) NOT NULL CHECK (scope_sha256 ~ '^[0-9a-f]{64}$'),
    object_key TEXT NOT NULL CHECK (octet_length(object_key) BETWEEN 1 AND 1024
        AND object_key !~ '^/|/$|(^|/)[.]{1,2}(/|$)' AND object_key NOT LIKE '%//%'
        AND object_key !~ '[[:cntrl:] ?#%]' AND strpos(object_key,chr(92))=0),
    version_id TEXT CHECK (octet_length(version_id) BETWEEN 1 AND 1024
        AND version_id<>'null' AND version_id !~ '[[:cntrl:] ]'),
    size_bytes BIGINT NOT NULL CHECK (size_bytes>0),
    sha256 VARCHAR(64) NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    released_at TIMESTAMPTZ,
    CHECK (artifact_digest=encode(sha256(convert_to(artifact_path,'UTF8')),'hex')),
    CHECK (artifact_path ~ ('^'||lower(provider)||'://[A-Za-z0-9.-]+/')
        AND regexp_replace(artifact_path,'^[^:]+://[^/]+/','')=object_key),
    CHECK ((released_at IS NULL AND descriptor_ref IS NOT NULL AND descriptor_ref=index_id)
        OR (released_at IS NOT NULL AND descriptor_ref IS NULL))
);
CREATE INDEX scalar_index_object_active ON scalar_index_object_revisions(descriptor_ref)
    WHERE descriptor_ref IS NOT NULL;

CREATE FUNCTION guard_scalar_index_object_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Scalar object receipts must survive retirement'; END IF;
    IF TG_OP='INSERT' OR OLD.version_id IS NULL THEN
        -- The build path takes the descriptor before the claim and the exact intent.
        PERFORM 1 FROM index_descriptors WHERE index_id=NEW.index_id FOR SHARE;
        IF TG_OP='INSERT' THEN
            IF NEW.version_id IS NOT NULL OR NOT EXISTS (
                SELECT 1 FROM index_build_claims b WHERE b.index_id=NEW.index_id
                 AND b.generation=NEW.generation AND b.owner_id=NEW.attempt_owner FOR SHARE
            ) THEN RAISE EXCEPTION 'Only the original scalar build may claim one PUT'; END IF;
        ELSIF NEW.version_id IS NULL OR (to_jsonb(OLD)-'version_id') IS DISTINCT FROM (to_jsonb(NEW)-'version_id')
        THEN RAISE EXCEPTION 'Scalar acknowledgement must match its reserved target'; END IF;
        IF NEW.released_at IS NOT NULL OR NOT EXISTS (
            SELECT 1 FROM scalar_index_artifact_intents i JOIN index_descriptors d USING(index_id)
             WHERE i.state='WRITING' AND i.artifact_digest=NEW.artifact_digest
               AND (i.artifact_path,i.index_id,i.generation,i.attempt_owner,i.data_file_path)
                  =(NEW.artifact_path,NEW.index_id,NEW.generation,NEW.attempt_owner,NEW.data_file_path)
               AND (d.tenant_id,d.catalog_name,d.schema_name,d.table_name)
                  =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.table_name)
             FOR SHARE OF i,d
        ) THEN RAISE EXCEPTION 'A scalar object requires its original WRITING owner'; END IF;
        PERFORM pg_advisory_xact_lock(17002,hashtext(NEW.artifact_path));
        IF EXISTS (SELECT 1 FROM index_file_mappings m WHERE md5(m.index_file_path)=md5(NEW.artifact_path)
                   AND m.index_file_path=NEW.artifact_path)
        THEN RAISE EXCEPTION 'A mapped scalar object cannot be rewritten'; END IF;
    ELSIF pg_trigger_depth()<>2 OR OLD.released_at IS NOT NULL OR NEW.released_at IS NULL
        OR (to_jsonb(OLD)-'descriptor_ref'-'released_at') IS DISTINCT FROM
           (to_jsonb(NEW)-'descriptor_ref'-'released_at')
        OR EXISTS (SELECT 1 FROM index_file_mappings m WHERE md5(m.index_file_path)=md5(OLD.artifact_path)
                    AND m.index_file_path=OLD.artifact_path)
        OR EXISTS (SELECT 1 FROM scalar_index_artifact_intents i WHERE i.artifact_digest=OLD.artifact_digest)
    THEN RAISE EXCEPTION 'A scalar object revision is immutable until exact retirement'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER scalar_index_revision_guard BEFORE INSERT OR UPDATE OR DELETE ON scalar_index_object_revisions
    FOR EACH ROW EXECUTE FUNCTION guard_scalar_index_object_revision();

-- V129 takes the path lock before these triggers. A shared artifact may span generations,
-- but a different source file, checksum, descriptor or pending delete can never own that revision.
CREATE FUNCTION fence_scalar_index_object_reference() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    path TEXT;
    receipt scalar_index_object_revisions%ROWTYPE;
BEGIN
    IF TG_TABLE_NAME='index_file_mappings' THEN path:=NEW.index_file_path;
    ELSE path:=NEW.artifact_path; END IF;
    IF path !~ '^(s3|oss)://' THEN RETURN NEW; END IF;
    SELECT * INTO receipt FROM scalar_index_object_revisions
     WHERE artifact_digest=encode(sha256(convert_to(path,'UTF8')),'hex');
    IF NOT FOUND THEN
        IF TG_TABLE_NAME='index_file_mappings' AND EXISTS (
            SELECT 1 FROM scalar_index_artifact_intents i
             WHERE i.artifact_digest=encode(sha256(convert_to(path,'UTF8')),'hex') AND i.artifact_path=path
        ) THEN RAISE EXCEPTION 'Unconfirmed scalar artifact cannot enter a mapping'; END IF;
        RETURN NEW;
    END IF;
    IF TG_TABLE_NAME='scalar_index_artifact_intents' OR receipt.released_at IS NOT NULL
        OR receipt.version_id IS NULL OR receipt.artifact_path<>path OR receipt.index_id<>NEW.index_id
        OR receipt.data_file_path<>NEW.data_file_path
        OR EXISTS (SELECT 1 FROM scalar_index_artifact_intents i WHERE i.artifact_digest=receipt.artifact_digest)
    THEN RAISE EXCEPTION 'Scalar object already belongs to another owner'; END IF;
    IF (receipt.size_bytes,receipt.sha256) IS DISTINCT FROM (NEW.index_size_bytes,lower(NEW.checksum))
    THEN RAISE EXCEPTION 'Scalar mapping differs from the exact PUT receipt'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER scalar_object_mapping_fence
    BEFORE INSERT OR UPDATE OF index_file_path,index_id,data_file_path,checksum,index_size_bytes ON index_file_mappings
    FOR EACH ROW EXECUTE FUNCTION fence_scalar_index_object_reference();
CREATE TRIGGER scalar_object_intent_fence
    BEFORE INSERT OR UPDATE OF artifact_path ON scalar_index_artifact_intents
    FOR EACH ROW EXECUTE FUNCTION fence_scalar_index_object_reference();

CREATE FUNCTION release_scalar_index_object_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE scalar_index_object_revisions SET released_at=clock_timestamp(),descriptor_ref=NULL
     WHERE artifact_digest=OLD.artifact_digest AND artifact_path=OLD.artifact_path
       AND index_id=OLD.index_id AND data_file_path=OLD.data_file_path AND released_at IS NULL;
    RETURN NULL;
END $$;
CREATE TRIGGER scalar_object_orphan_confirmation AFTER DELETE ON scalar_index_artifact_intents
    FOR EACH ROW WHEN (OLD.state='DELETE_PENDING') EXECUTE FUNCTION release_scalar_index_object_revision();
CREATE TRIGGER scalar_object_mapped_confirmation AFTER UPDATE OF state ON mapped_index_artifact_retirements
    FOR EACH ROW WHEN (OLD.state='PENDING' AND NEW.state='DELETED')
    EXECUTE FUNCTION release_scalar_index_object_revision();

-- A timeout before the original version acknowledgement must not turn into a deletion ticket.
CREATE FUNCTION guard_scalar_index_object_drain() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.artifact_path ~ '^(s3|oss)://' AND NOT EXISTS (
        SELECT 1 FROM scalar_index_object_revisions r
         WHERE r.artifact_digest=OLD.artifact_digest AND r.artifact_path=OLD.artifact_path
           AND r.index_id=OLD.index_id AND r.generation=OLD.generation AND r.attempt_owner=OLD.attempt_owner
           AND r.data_file_path=OLD.data_file_path AND r.version_id IS NOT NULL AND r.released_at IS NULL
    ) THEN RAISE EXCEPTION 'Unacknowledged scalar object must remain in WRITING'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER scalar_object_drain BEFORE UPDATE OF state ON scalar_index_artifact_intents
    FOR EACH ROW WHEN (OLD.state='WRITING' AND NEW.state<>'WRITING')
    EXECUTE FUNCTION guard_scalar_index_object_drain();
