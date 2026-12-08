-- Different retained logical sources can read one physical data object in the
-- same relational stage. Keep the original object ID and the ordered occurrence;
-- canonical split bytes include the logical source and its immutable snapshot.
ALTER TABLE artifact_build_page_sources
    DROP CONSTRAINT uq_artifact_build_page_source;

CREATE UNIQUE INDEX uq_artifact_build_page_split
    ON artifact_build_page_sources (tenant_id, job_id, page_id, LOWER(split_sha256))
    WHERE split_sha256 IS NOT NULL;

-- Rows predating the canonical split payload remain subject to their original
-- object-identity constraint; they cannot be dispatched without a payload.
CREATE UNIQUE INDEX uq_artifact_build_page_unresolved_source
    ON artifact_build_page_sources (tenant_id, job_id, page_id, source_object_id)
    WHERE split_sha256 IS NULL;
