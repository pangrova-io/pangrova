-- Generic incomplete managed-object transfer evidence. No path-only cleanup or separate GC authority.
CREATE TABLE managed_blob_multipart_transfers (
    backend_sha256 CHAR(64) NOT NULL CHECK (backend_sha256 ~ '^[a-f0-9]{64}$'),
    provider_upload_id TEXT NOT NULL CHECK (length(provider_upload_id) BETWEEN 1 AND 4096),
    blob_tenant_scope CHAR(64) NOT NULL CHECK (blob_tenant_scope ~ '^[a-f0-9]{64}$'),
    content_sha256 CHAR(64) NOT NULL CHECK (content_sha256 ~ '^[a-f0-9]{64}$'),
    content_bytes BIGINT NOT NULL CHECK (content_bytes > 0),
    owner_kind TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    source_sha256 CHAR(64) NOT NULL CHECK (source_sha256 ~ '^[a-f0-9]{64}$'),
    origin_execution_id TEXT NOT NULL,
    origin_task_id TEXT NOT NULL,
    origin_nonce_sha256 CHAR(64) NOT NULL CHECK (origin_nonce_sha256 ~ '^[a-f0-9]{64}$'),
    disposition TEXT CHECK (disposition IN ('OWN_COMPLETED','EXISTING','ABORTED')),
    authored_version TEXT,
    resolved_task_id TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    resolved_at TIMESTAMPTZ,
    PRIMARY KEY (backend_sha256,provider_upload_id),
    CHECK ((resolved_at IS NULL) = (disposition IS NULL)),
    CHECK ((resolved_task_id IS NULL) = (disposition IS NULL)),
    CHECK (authored_version IS NULL OR disposition = 'OWN_COMPLETED')
);
CREATE UNIQUE INDEX managed_blob_one_open_multipart_source
    ON managed_blob_multipart_transfers(owner_kind,owner_id,source_sha256) WHERE disposition IS NULL;
CREATE FUNCTION protect_managed_blob_multipart_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' OR
       ROW(OLD.backend_sha256,OLD.provider_upload_id,OLD.blob_tenant_scope,OLD.content_sha256,
           OLD.content_bytes,OLD.owner_kind,OLD.owner_id,OLD.source_sha256,OLD.origin_execution_id,
           OLD.origin_task_id,OLD.origin_nonce_sha256,OLD.created_at)
       IS DISTINCT FROM ROW(NEW.backend_sha256,NEW.provider_upload_id,NEW.blob_tenant_scope,NEW.content_sha256,
           NEW.content_bytes,NEW.owner_kind,NEW.owner_id,NEW.source_sha256,NEW.origin_execution_id,
           NEW.origin_task_id,NEW.origin_nonce_sha256,NEW.created_at)
       OR (OLD.disposition IS NOT NULL AND
           ROW(OLD.disposition,OLD.authored_version,OLD.resolved_task_id,OLD.resolved_at)
           IS DISTINCT FROM ROW(NEW.disposition,NEW.authored_version,NEW.resolved_task_id,NEW.resolved_at)) THEN
        RAISE EXCEPTION 'Managed multipart receipt identity and terminal evidence are immutable';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER protect_managed_blob_multipart_receipt BEFORE UPDATE OR DELETE ON managed_blob_multipart_transfers
FOR EACH ROW EXECUTE FUNCTION protect_managed_blob_multipart_receipt();
