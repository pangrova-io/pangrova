-- Existing V181 exact revision rows remain held: a historical version alone is not byte proof.
-- New reservations freeze a separate receipt protocol before any new registration.
ALTER TABLE managed_source_publications
    ADD COLUMN exact_receipt_protocol SMALLINT
        CHECK (exact_receipt_protocol IS NULL OR
            (exact_receipt_protocol=3 AND exact_revision_scope_sha256 IS NOT NULL));
ALTER TABLE managed_source_objects
    ADD COLUMN winner_write_sha256 TEXT
        CHECK (winner_write_sha256 IS NULL OR
            (exact_revision_provider IS NOT NULL AND exact_revision_provider='S3'
             AND purpose='WINNER_SIDECAR' AND size_bytes BETWEEN 1 AND 67108864
             AND winner_write_sha256 ~ '^[0-9a-f]{64}$'
             AND right(relative_path,80)='/transaction-' || winner_write_sha256 || '.pb'));
ALTER TABLE managed_source_cleanup_batches
    ADD COLUMN exact_receipt_sha256 TEXT
        CHECK (exact_receipt_sha256 IS NULL OR exact_receipt_sha256 ~ '^[0-9a-f]{64}$');

CREATE OR REPLACE VIEW managed_source_cleanup_holds AS
SELECT p.fingerprint, p.execution_id, p.dataset_uri, o.relative_path, o.size_bytes,
       o.purpose, o.cleanup_id,
       CASE WHEN o.s3_version_id IS NULL THEN 'MISSING_STORAGE_GENERATION'::TEXT
            WHEN p.exact_receipt_protocol IS DISTINCT FROM 3 OR o.winner_write_sha256 IS NULL
                THEN 'TYPED_RECLAIM_QUALIFICATION_REQUIRED'::TEXT
            WHEN p.exact_objects_sha256 IS NULL OR p.object_count IS NULL OR p.registered_count<>p.object_count
                THEN 'EXACT_INVENTORY_NOT_SEALED'::TEXT
            WHEN o.cleanup_id IS NOT NULL THEN 'EXACT_RECLAIM_ACK_PENDING'::TEXT
            ELSE 'SOURCE_PREPARATION_NOT_DRAINED'::TEXT END AS reason
FROM managed_source_objects o
JOIN managed_source_publications p ON p.fingerprint=o.fingerprint
WHERE o.deleted_at IS NULL
  AND (o.s3_version_id IS NULL OR ((p.exact_revision_scope_sha256 IS NOT NULL
       OR o.exact_revision_provider IS NOT NULL) AND
       (p.exact_receipt_protocol IS DISTINCT FROM 3 OR o.winner_write_sha256 IS NULL
        OR p.exact_objects_sha256 IS NULL OR p.object_count IS NULL OR p.registered_count<>p.object_count
        OR o.cleanup_id IS NOT NULL
        OR EXISTS (SELECT 1 FROM managed_source_prepare_invocations i
            WHERE i.fingerprint=p.fingerprint AND i.state<>'DRAINED'))))
  AND (p.state='ABORTED' OR (p.state='ACCEPTED' AND o.purpose='WINNER_SIDECAR'));
