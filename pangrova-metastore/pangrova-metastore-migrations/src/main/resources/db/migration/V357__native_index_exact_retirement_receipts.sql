-- The original artifact output is the receipt owner. Keep historical members
-- on hold and never infer absence from a path, manifest change, or training GC.
ALTER TABLE artifact_build_outputs
    ADD COLUMN native_index_reclaimed_at TIMESTAMPTZ(6),
    ADD COLUMN native_index_reclaim_observation TEXT,
    ADD COLUMN native_index_reclaim_absence_reason TEXT,
    ADD CONSTRAINT chk_native_index_exact_reclaim CHECK (
        num_nonnulls(native_index_reclaimed_at, native_index_reclaim_observation,
                     native_index_reclaim_absence_reason) = 0 OR (
            num_nonnulls(native_index_reclaimed_at, native_index_reclaim_observation,
                         native_index_reclaim_absence_reason) = 3
            AND exact_revision_provider IS NOT NULL AND exact_revision_provider IN ('S3','OSS')
            AND exact_revision_scope_sha256 IS NOT NULL AND exact_revision_key IS NOT NULL
            AND exact_revision_version IS NOT NULL
            AND native_index_reclaim_observation IN ('ALREADY_ABSENT','AFTER_DELETE_REQUEST')
            AND native_index_reclaim_absence_reason IN ('NO_SUCH_VERSION','NO_SUCH_KEY')
        )
    );

-- A terminal receipt remains with the original published job even if its
-- retired descriptor and manifest are later purged under the existing owner.
ALTER TABLE artifact_build_jobs
    ADD COLUMN native_index_reclaimed_at TIMESTAMPTZ(6),
    ADD CONSTRAINT chk_native_index_exact_terminal_reclaim CHECK (
        native_index_reclaimed_at IS NULL OR (
            state='PUBLISHED' AND artifact_type IN ('TEXT_INDEX','VECTOR_INDEX')
            AND published_object_count IS NOT NULL AND published_object_count > 0
            AND published_total_bytes IS NOT NULL AND published_total_bytes > 0
            AND manifest_sha256 IS NOT NULL
        )
    );
