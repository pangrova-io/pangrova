-- A key and byte length cannot identify a storage generation after a rewrite.
-- Only the original object's successful write response may supply this version.
ALTER TABLE managed_source_objects ADD COLUMN s3_version_id TEXT
    CHECK (s3_version_id IS NULL OR
           (octet_length(s3_version_id) BETWEEN 1 AND 1024 AND s3_version_id <> 'null'));

CREATE VIEW managed_source_cleanup_holds AS
SELECT p.fingerprint, p.execution_id, p.dataset_uri, o.relative_path, o.size_bytes,
       o.purpose, o.cleanup_id, 'MISSING_STORAGE_GENERATION'::TEXT AS reason
FROM managed_source_objects o
JOIN managed_source_publications p ON p.fingerprint = o.fingerprint
WHERE o.deleted_at IS NULL AND o.s3_version_id IS NULL
  AND (p.state = 'ABORTED' OR (p.state = 'ACCEPTED' AND o.purpose = 'WINNER_SIDECAR'));
