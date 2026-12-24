-- Drain and disable old Dataset artifact retirement providers before deployment.
-- This monotonic original row marks the handoff, not provider absence.
ALTER TABLE artifact_build_outputs ADD COLUMN training_reclaim_reserved_at TIMESTAMPTZ(6);
CREATE INDEX artifact_build_output_training_reclaim_identity ON artifact_build_outputs(
    COALESCE(exact_revision_provider,'S3'),
    md5(COALESCE(exact_revision_key,substring(opaque_uri from '^[a-z]+://[^/]+/(.*)$'))),
    md5(COALESCE(exact_revision_version,s3_version_id)))
    WHERE training_reclaim_reserved_at IS NOT NULL OR training_reclaimed_at IS NOT NULL;
-- The output row exists before any lifecycle owner can observe an exact deletion.
-- Existing receipts are untouched. A maintenance lease alone cannot retire an export.
CREATE OR REPLACE FUNCTION guard_dataset_reclaim_absence_receipt() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        RAISE EXCEPTION 'Dataset artifact cannot be created with a retirement receipt';
    END IF;
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'Dataset artifact absence receipt is immutable';
    END IF;
    IF OLD.training_reclaim_reserved_at IS NOT NULL AND
        (NEW.training_reclaim_reserved_at IS DISTINCT FROM OLD.training_reclaim_reserved_at
        OR (to_jsonb(NEW) - ARRAY['training_reclaimed_at','training_reclaim_observation','training_reclaim_absence_reason'])
           IS DISTINCT FROM
           (to_jsonb(OLD) - ARRAY['training_reclaimed_at','training_reclaim_observation','training_reclaim_absence_reason'])) THEN
        RAISE EXCEPTION 'Dataset artifact reclaim handoff is immutable';
    END IF;
    IF OLD.training_reclaimed_at IS NOT NULL THEN
        IF NEW.training_reclaim_reserved_at IS DISTINCT FROM OLD.training_reclaim_reserved_at THEN
            RAISE EXCEPTION 'Historical Dataset artifact absence cannot invent a reclaim handoff';
        END IF;
        IF
            (NEW.training_reclaimed_at,NEW.training_reclaim_observation,NEW.training_reclaim_absence_reason)
                IS DISTINCT FROM
            (OLD.training_reclaimed_at,OLD.training_reclaim_observation,OLD.training_reclaim_absence_reason)
            OR (OLD.training_reclaim_observation IS NOT NULL AND NEW IS DISTINCT FROM OLD) THEN
            RAISE EXCEPTION 'Dataset artifact absence receipt is immutable';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.training_reclaim_reserved_at IS NULL THEN
        -- Keep the original diagnostics for invalid unreserved absence writes; reject valid unreserved writes below.
        IF NEW.training_reclaim_observation IS NULL OR NEW.training_reclaim_absence_reason IS NULL THEN
            RAISE EXCEPTION 'Dataset retirement requires evidence for the original exact output';
        END IF;
    END IF;
    IF NEW.object_role <> 'TABULAR_DATA' OR NEW.object_scope <> 'WORK_UNIT'
        OR (to_jsonb(NEW) - ARRAY['training_reclaimed_at','training_reclaim_observation',
                                  'training_reclaim_absence_reason','training_reclaim_reserved_at'])
           IS DISTINCT FROM
           (to_jsonb(OLD) - ARRAY['training_reclaimed_at','training_reclaim_observation',
                                  'training_reclaim_absence_reason','training_reclaim_reserved_at']) THEN
        RAISE EXCEPTION 'Dataset retirement requires evidence for the original exact output';
    END IF;
    PERFORM 1 FROM training_dataset_lifecycle d
      WHERE d.tenant_id=OLD.tenant_id AND d.job_id=OLD.job_id
        AND d.state='RETIRING' AND d.pin_state='RELEASED'
        AND d.retention_until<=COALESCE(NEW.training_reclaimed_at,NEW.training_reclaim_reserved_at)
        AND (SELECT count(*)>0 AND count(*)=count(*) FILTER
                (WHERE m.pin_state='RELEASED' AND m.release_claim_id IS NOT NULL AND m.release_ack_at IS NOT NULL)
               FROM dataset_source_retention_members m
              WHERE (m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version)
                  = (d.tenant_id,d.catalog_name,d.schema_name,d.dataset_name,d.version))
        AND NOT EXISTS (
            SELECT 1 FROM training_dataset_read_leases r
              WHERE (r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version)
                  = (d.tenant_id,d.catalog_name,d.schema_name,d.dataset_name,d.version)
                AND r.state<>'DRAINED')
        AND EXISTS (
            SELECT 1 FROM artifact_build_jobs j
              JOIN artifact_execution_routes route ON route.tenant_id=j.tenant_id AND route.job_id=j.job_id
              WHERE j.tenant_id=d.tenant_id AND j.job_id=d.job_id
                AND ((j.state='PUBLISHED' AND EXISTS (
                    SELECT 1 FROM training_dataset_reclaim_headers h
                      JOIN training_dataset_reclaim_members m USING(tenant_id,job_id)
                     WHERE (h.tenant_id,h.job_id)=(j.tenant_id,j.job_id)
                       AND h.manifest_sha256=j.manifest_sha256
                       AND (m.page_id,m.object_id)=(OLD.page_id,OLD.object_id)
                       AND m.receipt_sha256=dataset_reclaim_receipt(OLD)))
                  OR (j.state IN ('FAILED','CANCELLED')
                    AND NOT EXISTS (SELECT 1 FROM training_dataset_reclaim_headers h
                        WHERE (h.tenant_id,h.job_id)=(j.tenant_id,j.job_id))
                    AND EXISTS (SELECT 1 FROM artifact_build_pages p
                        WHERE (p.tenant_id,p.job_id,p.page_id)=(j.tenant_id,j.job_id,OLD.page_id)
                          AND p.state='SUCCEEDED' AND octet_length(p.report_bytes) BETWEEN 1 AND 4194304
                          AND p.report_sha256=encode(sha256(p.report_bytes),'hex'))))
                AND NOT EXISTS (SELECT 1 FROM execution_anchor a WHERE a.execution_id=route.execution_id))
      FOR UPDATE OF d;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Dataset artifact absence requires a drained original retirement';
    END IF;
    IF NEW.training_reclaimed_at IS NOT NULL AND (OLD.training_reclaim_reserved_at IS NULL
        OR NEW.training_reclaim_observation IS NULL OR NEW.training_reclaim_absence_reason IS NULL) THEN
        RAISE EXCEPTION 'Dataset artifact absence requires its original reclaim handoff';
    END IF;
    RETURN NEW;
END $$;

DROP TRIGGER dataset_reclaim_receipt_on_insert ON artifact_build_outputs;
DROP TRIGGER dataset_reclaim_receipt_on_update ON artifact_build_outputs;
DROP TRIGGER dataset_reclaim_receipt_on_delete ON artifact_build_outputs;
CREATE TRIGGER dataset_reclaim_receipt_on_insert BEFORE INSERT ON artifact_build_outputs
    FOR EACH ROW WHEN (NEW.training_reclaimed_at IS NOT NULL OR NEW.training_reclaim_reserved_at IS NOT NULL)
    EXECUTE FUNCTION guard_dataset_reclaim_absence_receipt();
CREATE TRIGGER dataset_reclaim_receipt_on_update BEFORE UPDATE ON artifact_build_outputs
    FOR EACH ROW WHEN (OLD.training_reclaimed_at IS NOT NULL OR NEW.training_reclaimed_at IS NOT NULL
        OR OLD.training_reclaim_reserved_at IS NOT NULL OR NEW.training_reclaim_reserved_at IS NOT NULL)
    EXECUTE FUNCTION guard_dataset_reclaim_absence_receipt();
CREATE TRIGGER dataset_reclaim_receipt_on_delete BEFORE DELETE ON artifact_build_outputs
    FOR EACH ROW WHEN (OLD.training_reclaimed_at IS NOT NULL OR OLD.training_reclaim_reserved_at IS NOT NULL)
    EXECUTE FUNCTION guard_dataset_reclaim_absence_receipt();
