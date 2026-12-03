-- A complete, canonically verified export seals every original receipt, including zero-row
-- objects. Historical cohorts are sealed only after the application verifies the old manifest.
CREATE TABLE training_dataset_reclaim_headers (
    tenant_id TEXT NOT NULL,
    job_id TEXT NOT NULL,
    manifest_sha256 TEXT NOT NULL CHECK (manifest_sha256 ~ '^[0-9a-f]{64}$'),
    PRIMARY KEY (tenant_id,job_id),
    FOREIGN KEY (tenant_id,job_id) REFERENCES training_dataset_lifecycle(tenant_id,job_id)
);

CREATE TABLE training_dataset_reclaim_members (
    tenant_id TEXT NOT NULL,
    job_id TEXT NOT NULL,
    page_id TEXT NOT NULL,
    object_id TEXT NOT NULL,
    receipt_sha256 BYTEA NOT NULL CHECK (octet_length(receipt_sha256)=32),
    PRIMARY KEY (tenant_id,job_id,page_id,object_id),
    FOREIGN KEY (tenant_id,job_id,page_id,object_id)
        REFERENCES artifact_build_outputs(tenant_id,job_id,page_id,object_id),
    FOREIGN KEY (tenant_id,job_id) REFERENCES training_dataset_reclaim_headers(tenant_id,job_id)
        DEFERRABLE INITIALLY DEFERRED
);

CREATE FUNCTION dataset_reclaim_receipt(o artifact_build_outputs) RETURNS BYTEA
    LANGUAGE SQL STABLE STRICT AS $$
    SELECT sha256(convert_to(jsonb_build_array('dataset-reclaim-receipt-v1',
        o.tenant_id,o.job_id,o.page_id,o.object_id,o.opaque_uri,o.object_role,o.source_object_id,
        o.object_ordinal,o.object_scope,o.size_bytes,o.row_count,o.checksum_sha256,o.encryption_key_ref,
        o.s3_version_id,o.exact_revision_provider,o.exact_revision_scope_sha256,
        o.exact_revision_key,o.exact_revision_version)::text,'UTF8'))
$$;

CREATE FUNCTION guard_dataset_reclaim_index() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Training Dataset reclaim index is immutable';
END $$;

CREATE TRIGGER dataset_reclaim_headers_immutable BEFORE UPDATE OR DELETE ON training_dataset_reclaim_headers
    FOR EACH ROW EXECUTE FUNCTION guard_dataset_reclaim_index();
CREATE TRIGGER dataset_reclaim_members_immutable BEFORE UPDATE OR DELETE ON training_dataset_reclaim_members
    FOR EACH ROW EXECUTE FUNCTION guard_dataset_reclaim_index();

CREATE FUNCTION guard_dataset_reclaim_membership() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM training_dataset_lifecycle d JOIN (SELECT DISTINCT tenant_id,job_id FROM added) a
        USING(tenant_id,job_id) ORDER BY d.tenant_id,d.job_id FOR UPDATE OF d;
    IF EXISTS (SELECT 1 FROM added JOIN training_dataset_reclaim_headers USING(tenant_id,job_id)) THEN
        RAISE EXCEPTION 'Training Dataset reclaim membership is already sealed';
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER dataset_reclaim_membership_closed AFTER INSERT ON training_dataset_reclaim_members
    REFERENCING NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION guard_dataset_reclaim_membership();

CREATE INDEX dataset_unacknowledged_reclaim_page ON artifact_build_outputs(tenant_id,job_id,page_id,object_id)
    WHERE training_reclaimed_at IS NULL AND s3_version_id IS NOT NULL
        AND object_role='TABULAR_DATA' AND object_scope='WORK_UNIT';
CREATE INDEX dataset_unacknowledged_outputs ON artifact_build_outputs(tenant_id,job_id)
    WHERE training_reclaimed_at IS NULL;
CREATE INDEX dataset_uncertain_reclaim_attempts ON artifact_build_pages(tenant_id,job_id)
    WHERE attempt_id>=0 AND (state<>'SUCCEEDED' OR attempt_id>0);
CREATE INDEX dataset_due_retention ON training_dataset_lifecycle
    (GREATEST(retention_until,cleanup_retry_at),tenant_id,catalog_name,schema_name,dataset_name,version)
    WHERE state<>'RETIRED';
