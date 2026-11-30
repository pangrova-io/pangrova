-- Exact immutable Stage import evidence. This lifecycle does not authorize physical Blob deletion.
CREATE TABLE stage_import_manifests (
    import_id UUID PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    execution_id TEXT NOT NULL UNIQUE,
    manifest_sha256 CHAR(64) NOT NULL CHECK (manifest_sha256 ~ '^[a-f0-9]{64}$'),
    manifest_json JSONB NOT NULL,
    table_id TEXT NOT NULL,
    snapshot_version BIGINT CHECK (snapshot_version > 0),
    commit_identity CHAR(64) CHECK (commit_identity ~ '^[a-f0-9]{64}$'),
    aborted BOOLEAN NOT NULL DEFAULT FALSE,
    abort_code TEXT CHECK (abort_code ~ '^[A-Za-z0-9_.-]{1,128}$'),
    snapshot_manifest_sha256 CHAR(64) CHECK (snapshot_manifest_sha256 ~ '^[a-f0-9]{64}$'),
    CHECK ((snapshot_version IS NULL) = (commit_identity IS NULL)),
    CHECK ((snapshot_version IS NULL) = (snapshot_manifest_sha256 IS NULL)),
    CHECK (NOT aborted OR snapshot_version IS NULL),
    CHECK (abort_code IS NULL OR aborted),
    UNIQUE (import_id, tenant_id)
);
CREATE TABLE stage_import_manifest_sources (
    import_id UUID NOT NULL REFERENCES stage_import_manifests(import_id),
    source_sha256 CHAR(64) NOT NULL CHECK (source_sha256 ~ '^[a-f0-9]{64}$'),
    relative_path TEXT NOT NULL,
    immutable_version TEXT NOT NULL CHECK (immutable_version <> '' AND immutable_version <> 'null'),
    etag TEXT NOT NULL,
    size_bytes BIGINT NOT NULL CHECK (size_bytes >= 0),
    PRIMARY KEY (import_id,source_sha256),
    UNIQUE (import_id,relative_path)
);
CREATE TABLE stage_import_copy_admissions (
    nonce_sha256 CHAR(64) PRIMARY KEY CHECK (nonce_sha256 ~ '^[a-f0-9]{64}$'),
    import_id UUID NOT NULL REFERENCES stage_import_manifests(import_id),
    source_sha256 CHAR(64) NOT NULL,
    manifest_sha256 CHAR(64) NOT NULL CHECK (manifest_sha256 ~ '^[a-f0-9]{64}$'),
    attempt_json JSONB NOT NULL,
    execution_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    owner_incarnation TEXT NOT NULL,
    owner_fencing_token BIGINT NOT NULL CHECK (owner_fencing_token > 0),
    deadline_epoch_ms BIGINT NOT NULL CHECK (deadline_epoch_ms > 0),
    redeemed BOOLEAN NOT NULL DEFAULT FALSE,
    closed_result_sha256 CHAR(64) CHECK (closed_result_sha256 ~ '^[a-f0-9]{64}$'),
    closed_succeeded BOOLEAN,
    closed_result_bytes BYTEA CHECK (octet_length(closed_result_bytes) BETWEEN 1 AND 65536),
    closed_kind TEXT CHECK (closed_kind IN ('RESULT','PREDECESSOR_SEAL')),
    CHECK ((closed_result_sha256 IS NULL) = (closed_succeeded IS NULL)),
    CHECK ((closed_result_sha256 IS NULL) = (closed_result_bytes IS NULL)),
    CHECK ((closed_result_sha256 IS NULL) = (closed_kind IS NULL)),
    CHECK (closed_kind IS DISTINCT FROM 'PREDECESSOR_SEAL' OR NOT closed_succeeded),
    UNIQUE (execution_id,task_id),
    FOREIGN KEY (import_id,source_sha256) REFERENCES stage_import_manifest_sources
);
CREATE UNIQUE INDEX stage_import_one_open_source_attempt
    ON stage_import_copy_admissions(import_id,source_sha256) WHERE closed_result_sha256 IS NULL;
CREATE TABLE stage_import_copy_receipts (
    import_id UUID NOT NULL,
    tenant_id TEXT NOT NULL,
    source_sha256 CHAR(64) NOT NULL,
    blob_tenant_scope CHAR(64) NOT NULL CHECK (blob_tenant_scope ~ '^[a-f0-9]{64}$'),
    content_sha256 CHAR(64) NOT NULL CHECK (content_sha256 ~ '^[a-f0-9]{64}$'),
    content_bytes BIGINT NOT NULL CHECK (content_bytes >= 0),
    mime_type TEXT NOT NULL,
    backend_sha256 CHAR(64) NOT NULL CHECK (backend_sha256 ~ '^[a-f0-9]{64}$'),
    prepared_nonce_sha256 CHAR(64) NOT NULL REFERENCES stage_import_copy_admissions(nonce_sha256),
    verified_nonce_sha256 CHAR(64) REFERENCES stage_import_copy_admissions(nonce_sha256),
    governed_file_uri TEXT,
    joined_result_sha256 CHAR(64) CHECK (joined_result_sha256 ~ '^[a-f0-9]{64}$'),
    joined_nonce_sha256 CHAR(64) REFERENCES stage_import_copy_admissions(nonce_sha256),
    CHECK ((joined_result_sha256 IS NULL) = (joined_nonce_sha256 IS NULL)),
    CHECK ((verified_nonce_sha256 IS NULL) = (governed_file_uri IS NULL)),
    CHECK (joined_result_sha256 IS NULL OR verified_nonce_sha256 IS NOT NULL),
    PRIMARY KEY (import_id,source_sha256),
    FOREIGN KEY (import_id,source_sha256) REFERENCES stage_import_manifest_sources,
    FOREIGN KEY (import_id,tenant_id) REFERENCES stage_import_manifests(import_id,tenant_id)
);
CREATE INDEX stage_import_prepared_blob_idx ON stage_import_copy_receipts
    (blob_tenant_scope,content_sha256,content_bytes,backend_sha256);

CREATE TABLE query_evidence_retention (
    execution_id TEXT NOT NULL,
    owner_kind TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    PRIMARY KEY (execution_id,owner_kind,owner_id)
);
CREATE TABLE stage_import_write_bindings (
    import_id UUID PRIMARY KEY REFERENCES stage_import_manifests(import_id),
    child_execution_id TEXT NOT NULL UNIQUE,
    binding_json JSONB NOT NULL
);
CREATE TABLE stage_import_snapshot_blob_roots (
    import_id UUID NOT NULL,
    tenant_id TEXT NOT NULL,
    table_id TEXT NOT NULL,
    snapshot_version BIGINT NOT NULL CHECK(snapshot_version > 0),
    blob_tenant_scope CHAR(64) NOT NULL CHECK (blob_tenant_scope ~ '^[a-f0-9]{64}$'),
    content_sha256 CHAR(64) NOT NULL CHECK (content_sha256 ~ '^[a-f0-9]{64}$'),
    content_bytes BIGINT NOT NULL CHECK (content_bytes >= 0),
    backend_sha256 CHAR(64) NOT NULL CHECK (backend_sha256 ~ '^[a-f0-9]{64}$'),
    PRIMARY KEY (import_id,blob_tenant_scope,content_sha256,content_bytes,backend_sha256),
    FOREIGN KEY (import_id,tenant_id) REFERENCES stage_import_manifests(import_id,tenant_id)
);
CREATE INDEX stage_import_snapshot_roots_idx ON stage_import_snapshot_blob_roots(tenant_id,table_id,snapshot_version);
CREATE INDEX stage_import_retained_blob_idx ON stage_import_snapshot_blob_roots
    (blob_tenant_scope,content_sha256,content_bytes,backend_sha256);

CREATE FUNCTION protect_stage_import_manifest() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'UPDATE'
        OR ROW(OLD.import_id,OLD.tenant_id,OLD.execution_id,OLD.manifest_sha256,OLD.manifest_json,OLD.table_id)
           IS DISTINCT FROM
           ROW(NEW.import_id,NEW.tenant_id,NEW.execution_id,NEW.manifest_sha256,NEW.manifest_json,NEW.table_id)
        OR (OLD.aborted AND (NOT NEW.aborted OR OLD.abort_code IS DISTINCT FROM NEW.abort_code))
        OR (OLD.snapshot_version IS NOT NULL AND ROW(OLD.snapshot_version,OLD.commit_identity,OLD.snapshot_manifest_sha256)
              IS DISTINCT FROM ROW(NEW.snapshot_version,NEW.commit_identity,NEW.snapshot_manifest_sha256)) THEN
        RAISE EXCEPTION 'Stage import manifest and terminal identity are immutable';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER protect_stage_import_manifest BEFORE UPDATE OR DELETE ON stage_import_manifests
FOR EACH ROW EXECUTE FUNCTION protect_stage_import_manifest();
CREATE FUNCTION reject_stage_import_evidence_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Stage import source and write evidence are immutable';
END;
$$;
CREATE TRIGGER protect_stage_import_sources BEFORE UPDATE OR DELETE ON stage_import_manifest_sources
FOR EACH ROW EXECUTE FUNCTION reject_stage_import_evidence_mutation();
CREATE TRIGGER protect_stage_import_write_binding BEFORE UPDATE OR DELETE ON stage_import_write_bindings
FOR EACH ROW EXECUTE FUNCTION reject_stage_import_evidence_mutation();

-- A deferred Stage publication owns exact child query and redo evidence until reconciliation.
CREATE FUNCTION retain_deferred_query_evidence() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM query_evidence_retention h WHERE h.execution_id=OLD.query_id) THEN
        RAISE EXCEPTION 'Query evidence retained by an exact deferred workflow';
    END IF;
    RETURN OLD;
END;
$$;
CREATE TRIGGER retain_stage_query_evidence BEFORE DELETE ON query_state_journal
FOR EACH ROW EXECUTE FUNCTION retain_deferred_query_evidence();
CREATE TRIGGER retain_stage_write_evidence BEFORE DELETE ON write_commit_journal
FOR EACH ROW EXECUTE FUNCTION retain_deferred_query_evidence();
