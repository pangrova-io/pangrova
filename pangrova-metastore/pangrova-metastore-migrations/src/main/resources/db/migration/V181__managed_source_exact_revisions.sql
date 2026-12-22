-- The original Native membership proof is unchanged. A new source reservation freezes
-- the exact non-secret route before SDK preparation; historical reservations remain unscoped.
ALTER TABLE managed_source_publications
    ADD COLUMN exact_revision_scope_sha256 TEXT
        CHECK (exact_revision_scope_sha256 IS NULL OR
            (dataset_uri LIKE 's3://%' AND exact_revision_scope_sha256 ~ '^[0-9a-f]{64}$'));


-- Preserve the v1 Native page/aggregate proof byte-for-byte. Independently commit
-- the derived provider-neutral receipt set for newly scoped publications.
ALTER TABLE managed_source_publications
    ADD COLUMN exact_objects_sha256 BYTEA
        CHECK (exact_objects_sha256 IS NULL OR
            (exact_revision_scope_sha256 IS NOT NULL AND octet_length(exact_objects_sha256)=32));
ALTER TABLE managed_source_object_pages
    ADD COLUMN exact_revision_sha256 BYTEA
        CHECK (exact_revision_sha256 IS NULL OR octet_length(exact_revision_sha256)=32);
ALTER TABLE managed_source_objects
    ADD COLUMN exact_revision_provider TEXT,
    ADD COLUMN exact_revision_scope_sha256 TEXT,
    ADD COLUMN exact_revision_key TEXT,
    ADD COLUMN exact_revision_version TEXT,
    ADD CONSTRAINT chk_managed_source_exact_revision CHECK (
        num_nonnulls(exact_revision_provider, exact_revision_scope_sha256,
                     exact_revision_key, exact_revision_version)=0
        OR (
            num_nonnulls(exact_revision_provider, exact_revision_scope_sha256,
                         exact_revision_key, exact_revision_version)=4
            AND purpose='WINNER_SIDECAR'
            AND exact_revision_provider='S3'
            AND exact_revision_scope_sha256 ~ '^[0-9a-f]{64}$'
            AND octet_length(exact_revision_key) BETWEEN 1 AND 1024
            AND octet_length(exact_revision_version) BETWEEN 1 AND 1024
            AND exact_revision_version<>'null' AND exact_revision_version !~ '[[:cntrl:] ]'
            AND s3_version_id IS NOT NULL AND exact_revision_version=s3_version_id
        )
    );


ALTER TABLE managed_source_publications
    ADD CONSTRAINT chk_managed_source_sealed_exact_revisions CHECK (
        exact_revision_scope_sha256 IS NULL OR state NOT IN ('PREPARED','ACCEPTED')
        OR exact_objects_sha256 IS NOT NULL
    );

-- A newly scoped identity is not sufficient destructive I/O evidence: the
-- original sidecar checksum and qualified exact provider absence must also be
-- authorized before moving this cohort to a shared reclaim operation.
CREATE OR REPLACE VIEW managed_source_cleanup_holds AS
SELECT p.fingerprint, p.execution_id, p.dataset_uri, o.relative_path, o.size_bytes,
       o.purpose, o.cleanup_id,
       CASE WHEN o.s3_version_id IS NULL THEN 'MISSING_STORAGE_GENERATION'::TEXT
            ELSE 'TYPED_RECLAIM_QUALIFICATION_REQUIRED'::TEXT END AS reason
FROM managed_source_objects o
JOIN managed_source_publications p ON p.fingerprint=o.fingerprint
WHERE o.deleted_at IS NULL
  AND (o.s3_version_id IS NULL OR p.exact_revision_scope_sha256 IS NOT NULL
       OR o.exact_revision_provider IS NOT NULL)
  AND (p.state='ABORTED' OR (p.state='ACCEPTED' AND o.purpose='WINNER_SIDECAR'));
