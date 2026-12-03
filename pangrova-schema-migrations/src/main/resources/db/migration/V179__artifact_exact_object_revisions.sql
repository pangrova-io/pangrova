-- The original worker report and v1 digest remain immutable. New ordered artifact pages
-- attach an exact provider/route/key/version proof only from the frozen authority and
-- the provider's actual write acknowledgement. Historical rows are deliberately not backfilled.
ALTER TABLE artifact_build_outputs
    ADD COLUMN exact_revision_provider TEXT,
    ADD COLUMN exact_revision_scope_sha256 TEXT,
    ADD COLUMN exact_revision_key TEXT,
    ADD COLUMN exact_revision_version TEXT,
    ADD CONSTRAINT chk_artifact_exact_revision CHECK (
        num_nonnulls(exact_revision_provider, exact_revision_scope_sha256,
                     exact_revision_key, exact_revision_version) = 0
        OR (
            num_nonnulls(exact_revision_provider, exact_revision_scope_sha256,
                         exact_revision_key, exact_revision_version) = 4
            AND exact_revision_scope_sha256 ~ '^[0-9a-f]{64}$'
            AND octet_length(exact_revision_key) BETWEEN 1 AND 1024
            AND octet_length(exact_revision_version) BETWEEN 1 AND 1024
            AND exact_revision_version <> 'null'
            AND exact_revision_version !~ '[[:cntrl:] ]'
            AND exact_revision_key !~ '[[:cntrl:]%?#]'
            AND strpos(exact_revision_key, chr(92)) = 0
            AND exact_revision_key !~ '(^|/)([.]|[.][.])(/|$)|//|^/|/$'
            AND COALESCE(exact_revision_key = substring(opaque_uri FROM '^[a-z0-9]+://[^/]+/(.+)$'), FALSE)
            AND CASE exact_revision_provider
                WHEN 'S3' THEN opaque_uri LIKE 's3://%' AND s3_version_id IS NOT NULL
                    AND exact_revision_version = s3_version_id
                WHEN 'OSS' THEN opaque_uri LIKE 'oss://%' AND s3_version_id IS NULL
                    AND octet_length(exact_revision_key) <= 1023
                ELSE FALSE
            END
        )
    );
