-- Quiesce old scalar retirement coordinators and drain their provider requests before migration.
-- The original receipt retains the pre-I/O handoff, not proof that deletion completed.
ALTER TABLE scalar_index_object_revisions ADD COLUMN reclaim_reserved_at TIMESTAMPTZ(6);
ALTER TABLE scalar_index_object_revisions ADD CONSTRAINT chk_scalar_exact_reclaim_handoff
    CHECK (reclaim_reserved_at IS NULL OR version_id IS NOT NULL);
CREATE INDEX scalar_exact_reclaim_identity
    ON scalar_index_object_revisions(provider,md5(object_key),md5(version_id))
    WHERE reclaim_reserved_at IS NOT NULL OR released_at IS NOT NULL;

CREATE OR REPLACE FUNCTION guard_scalar_index_object_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Scalar object receipts must survive retirement'; END IF;
    IF TG_OP='INSERT' OR OLD.version_id IS NULL THEN
        -- The build path takes the descriptor before the claim and the exact intent.
        PERFORM 1 FROM index_descriptors WHERE index_id=NEW.index_id FOR SHARE;
        IF TG_OP='INSERT' THEN
            IF NEW.version_id IS NOT NULL OR NOT EXISTS (
                SELECT 1 FROM index_build_claims b WHERE b.index_id=NEW.index_id
                 AND b.generation=NEW.generation AND b.owner_id=NEW.attempt_owner FOR SHARE
            ) THEN RAISE EXCEPTION 'Only the original scalar build may claim one PUT'; END IF;
        ELSIF NEW.version_id IS NULL OR (to_jsonb(OLD)-'version_id') IS DISTINCT FROM (to_jsonb(NEW)-'version_id')
        THEN RAISE EXCEPTION 'Scalar acknowledgement must match its reserved target'; END IF;
        IF NEW.released_at IS NOT NULL OR NEW.reclaim_reserved_at IS NOT NULL OR NOT EXISTS (
            SELECT 1 FROM scalar_index_artifact_intents i JOIN index_descriptors d USING(index_id)
             WHERE i.state='WRITING' AND i.artifact_digest=NEW.artifact_digest
               AND (i.artifact_path,i.index_id,i.generation,i.attempt_owner,i.data_file_path)
                  =(NEW.artifact_path,NEW.index_id,NEW.generation,NEW.attempt_owner,NEW.data_file_path)
               AND (d.tenant_id,d.catalog_name,d.schema_name,d.table_name)
                  =(NEW.tenant_id,NEW.catalog_name,NEW.schema_name,NEW.table_name)
             FOR SHARE OF i,d
        ) THEN RAISE EXCEPTION 'A scalar object requires its original WRITING owner'; END IF;
        PERFORM pg_advisory_xact_lock(17002,hashtext(NEW.artifact_path));
        IF EXISTS (SELECT 1 FROM index_file_mappings m WHERE md5(m.index_file_path)=md5(NEW.artifact_path)
                   AND m.index_file_path=NEW.artifact_path)
        THEN RAISE EXCEPTION 'A mapped scalar object cannot be rewritten'; END IF;
    ELSIF OLD.released_at IS NULL AND OLD.version_id IS NOT NULL
        AND NEW.reclaim_reserved_at IS NOT NULL AND NEW.reclaim_reserved_at IS DISTINCT FROM OLD.reclaim_reserved_at
        AND OLD.reclaim_reserved_at IS NULL THEN
        IF (to_jsonb(OLD)-'reclaim_reserved_at') IS DISTINCT FROM (to_jsonb(NEW)-'reclaim_reserved_at')
            OR EXISTS (SELECT 1 FROM index_file_mappings m WHERE md5(m.index_file_path)=md5(OLD.artifact_path)
                       AND m.index_file_path=OLD.artifact_path)
            OR NOT (
                EXISTS (SELECT 1 FROM scalar_index_artifact_intents i
                    WHERE i.artifact_digest=OLD.artifact_digest AND i.artifact_path=OLD.artifact_path
                    AND i.index_id=OLD.index_id AND i.generation=OLD.generation AND i.attempt_owner=OLD.attempt_owner
                    AND i.data_file_path=OLD.data_file_path AND i.state='DELETE_PENDING'
                    AND NOT EXISTS (SELECT 1 FROM index_build_claims c WHERE c.index_id=i.index_id
                        AND c.generation=i.generation AND c.owner_id=i.attempt_owner))
                OR EXISTS (SELECT 1 FROM mapped_index_artifact_retirements a
                    WHERE a.artifact_digest=OLD.artifact_digest AND a.artifact_path=OLD.artifact_path
                    AND a.index_id=OLD.index_id AND a.data_file_path=OLD.data_file_path
                    AND a.tenant_id=OLD.tenant_id AND a.catalog_name=OLD.catalog_name
                    AND a.schema_name=OLD.schema_name AND a.table_name=OLD.table_name
                    AND a.descriptor_ref=OLD.index_id AND a.state='PENDING'
                    AND NOT EXISTS (SELECT 1 FROM scalar_index_artifact_intents i
                        WHERE i.artifact_digest=OLD.artifact_digest))
            ) THEN RAISE EXCEPTION 'Scalar reclaim handoff requires its original retired owner'; END IF;
    ELSIF OLD.reclaim_reserved_at IS NOT NULL AND to_jsonb(OLD)=to_jsonb(NEW) THEN
        RETURN NEW;
    ELSIF pg_trigger_depth()<>2 OR OLD.reclaim_reserved_at IS NULL OR OLD.released_at IS NOT NULL OR NEW.released_at IS NULL
        OR (to_jsonb(OLD)-'descriptor_ref'-'released_at') IS DISTINCT FROM
           (to_jsonb(NEW)-'descriptor_ref'-'released_at')
        OR EXISTS (SELECT 1 FROM index_file_mappings m WHERE md5(m.index_file_path)=md5(OLD.artifact_path)
                    AND m.index_file_path=OLD.artifact_path)
        OR EXISTS (SELECT 1 FROM scalar_index_artifact_intents i WHERE i.artifact_digest=OLD.artifact_digest)
    THEN RAISE EXCEPTION 'A scalar object revision is immutable until exact retirement'; END IF;
    RETURN NEW;
END $$;
