-- Before migrating, stop and drain all old Native index retirement coordinators.
-- Disable their original retirement provider credential/role and wait for the
-- old leader epoch to release and any already-issued provider requests to settle.
-- Only resume retirement with the new signed release role after this migration.
-- The original artifact output now owns this pre-I/O reservation. It is not
-- a provider-absence claim and must not be backfilled from a retry timestamp.
ALTER TABLE artifact_build_outputs ADD COLUMN native_index_reclaim_reserved_at TIMESTAMPTZ(6);
ALTER TABLE artifact_build_outputs ADD CONSTRAINT chk_native_index_exact_reclaim_reservation CHECK (
    native_index_reclaim_reserved_at IS NULL OR
        (exact_revision_provider IS NOT NULL AND exact_revision_provider IN ('S3','OSS') AND exact_revision_scope_sha256 IS NOT NULL
         AND exact_revision_key IS NOT NULL AND exact_revision_version IS NOT NULL));

-- Lookup by physical version even when an external media profile aliases the
-- original provider route. Hash candidates always require exact key/version.
CREATE INDEX artifact_build_output_native_reclaim_identity
    ON artifact_build_outputs(exact_revision_provider,md5(exact_revision_key),md5(exact_revision_version))
    WHERE native_index_reclaim_reserved_at IS NOT NULL OR native_index_reclaimed_at IS NOT NULL;

CREATE FUNCTION guard_native_index_reclaim_handoff() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' OR TG_OP='DELETE' THEN
        RAISE EXCEPTION 'Native index reclaim evidence must retain its original immutable output';
    END IF;
    IF (OLD.native_index_reclaim_reserved_at IS NOT NULL OR OLD.native_index_reclaimed_at IS NOT NULL)
        AND (ROW(NEW.tenant_id,NEW.job_id,NEW.page_id,NEW.object_id,NEW.opaque_uri,NEW.checksum_sha256,
                 NEW.size_bytes,NEW.exact_revision_provider,NEW.exact_revision_scope_sha256,
                 NEW.exact_revision_key,NEW.exact_revision_version,NEW.native_index_reclaim_reserved_at)
             IS DISTINCT FROM ROW(OLD.tenant_id,OLD.job_id,OLD.page_id,OLD.object_id,OLD.opaque_uri,
                 OLD.checksum_sha256,OLD.size_bytes,OLD.exact_revision_provider,OLD.exact_revision_scope_sha256,
                 OLD.exact_revision_key,OLD.exact_revision_version,OLD.native_index_reclaim_reserved_at)
            OR (OLD.native_index_reclaimed_at IS NOT NULL AND
                ROW(NEW.native_index_reclaimed_at,NEW.native_index_reclaim_observation,NEW.native_index_reclaim_absence_reason)
                IS DISTINCT FROM ROW(OLD.native_index_reclaimed_at,OLD.native_index_reclaim_observation,
                    OLD.native_index_reclaim_absence_reason))) THEN
        RAISE EXCEPTION 'Native index reclaim handoff or observation is irreversible';
    END IF;
    IF OLD.native_index_reclaim_reserved_at IS NULL AND NEW.native_index_reclaim_reserved_at IS NOT NULL
        AND NOT EXISTS (
            SELECT 1 FROM artifact_build_jobs j
            JOIN artifact_snapshot_pins p ON p.tenant_id=j.tenant_id AND p.job_id=j.job_id
                AND p.index_id=j.artifact_id AND p.generation::text=j.staging_generation
                AND p.source_id=j.source_id AND p.source_snapshot=j.source_snapshot
            JOIN index_generation_manifests m ON m.index_id=p.index_id AND m.generation=p.generation
                AND m.source_id=p.source_id AND m.source_snapshot=p.source_snapshot
                AND m.manifest_sha256=j.manifest_sha256 AND m.artifact_type=j.artifact_type
            WHERE j.tenant_id=OLD.tenant_id AND j.job_id=OLD.job_id
                AND j.state='PUBLISHED' AND j.artifact_type IN ('TEXT_INDEX','VECTOR_INDEX')
                AND j.expected_pages=j.completed_pages AND j.native_index_reclaimed_at IS NULL
                AND m.state='RETIRED' AND m.retired_at IS NOT NULL
                AND p.owner_kind='INDEX' AND p.state='PINNED'
                AND NOT EXISTS (SELECT 1 FROM artifact_snapshot_pin_references r
                    WHERE r.tenant_id=p.tenant_id AND r.pin_owner=p.pin_owner)) THEN
        RAISE EXCEPTION 'Native index reclaim handoff requires its retired original index owner';
    END IF;
    IF OLD.native_index_reclaimed_at IS NULL AND NEW.native_index_reclaimed_at IS NOT NULL
        AND NEW.native_index_reclaim_reserved_at IS NULL THEN
        RAISE EXCEPTION 'Native index absence requires its original reclaim handoff';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER native_index_reclaim_handoff_on_insert BEFORE INSERT ON artifact_build_outputs
    FOR EACH ROW WHEN (NEW.native_index_reclaim_reserved_at IS NOT NULL OR NEW.native_index_reclaimed_at IS NOT NULL)
    EXECUTE FUNCTION guard_native_index_reclaim_handoff();
CREATE TRIGGER native_index_reclaim_handoff_on_update BEFORE UPDATE ON artifact_build_outputs
    FOR EACH ROW WHEN (OLD.native_index_reclaim_reserved_at IS NOT NULL OR OLD.native_index_reclaimed_at IS NOT NULL
        OR NEW.native_index_reclaim_reserved_at IS NOT NULL OR NEW.native_index_reclaimed_at IS NOT NULL)
    EXECUTE FUNCTION guard_native_index_reclaim_handoff();
CREATE TRIGGER native_index_reclaim_handoff_on_delete BEFORE DELETE ON artifact_build_outputs
    FOR EACH ROW WHEN (OLD.native_index_reclaim_reserved_at IS NOT NULL OR OLD.native_index_reclaimed_at IS NOT NULL)
    EXECUTE FUNCTION guard_native_index_reclaim_handoff();
