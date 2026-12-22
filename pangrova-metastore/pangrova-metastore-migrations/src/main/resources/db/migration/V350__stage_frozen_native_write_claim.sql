-- Record the exact qualified child in its original Stage job. This is not a new queue or an execution grant.
-- V234 continues to reject exact Stage child anchor, SQL, redo, receipts and publication.
ALTER TABLE stage_import_jobs ADD COLUMN frozen_native_write_claim JSONB;
ALTER TABLE stage_import_jobs ADD CONSTRAINT stage_frozen_native_write_claim_shape CHECK (
    frozen_native_write_claim IS NULL OR (
        submission_json->>'publicationMode'='EXACT_VERSIONED' AND child_submission_started
        AND manifest_sha256 IS NOT NULL AND jsonb_typeof(frozen_native_write_claim)='object'
        AND frozen_native_write_claim ?& ARRAY['childExecutionId','readIssuanceId','rowManifestSha256','physicalProjectionSha256',
            'qualificationSha256','workerId','workerAdmissionDomainId','workerIncarnationId','workerInventorySha256']
        AND frozen_native_write_claim - ARRAY['childExecutionId','readIssuanceId','rowManifestSha256','physicalProjectionSha256',
            'qualificationSha256','workerId','workerAdmissionDomainId','workerIncarnationId','workerInventorySha256']
            = '{}'::jsonb
        AND (frozen_native_write_claim->>'rowManifestSha256' ~ '^[0-9a-f]{64}$') IS TRUE
        AND (frozen_native_write_claim->>'physicalProjectionSha256' ~ '^[0-9a-f]{64}$') IS TRUE
        AND (frozen_native_write_claim->>'qualificationSha256' ~ '^[0-9a-f]{64}$') IS TRUE
        AND (frozen_native_write_claim->>'workerInventorySha256' ~ '^[0-9a-f]{64}$') IS TRUE
        AND (length(frozen_native_write_claim->>'workerId') BETWEEN 1 AND 64) IS TRUE
        AND (frozen_native_write_claim->>'childExecutionId')::uuid IS NOT NULL
        AND (frozen_native_write_claim->>'readIssuanceId')::uuid IS NOT NULL
        AND (frozen_native_write_claim->>'workerAdmissionDomainId')::uuid IS NOT NULL
        AND (frozen_native_write_claim->>'workerIncarnationId')::uuid IS NOT NULL
    )
);

DO $migration$
DECLARE owner_schema TEXT := current_schema();
BEGIN
    EXECUTE format($definition$
CREATE FUNCTION %1$I.protect_stage_frozen_native_write_claim() RETURNS TRIGGER LANGUAGE plpgsql AS $body$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.frozen_native_write_claim IS NOT NULL THEN
            RAISE EXCEPTION 'Frozen Stage write claim requires the original job and read';
        END IF;
        RETURN NEW;
    END IF;
    IF OLD.frozen_native_write_claim IS NOT NULL THEN
        IF NEW.frozen_native_write_claim IS DISTINCT FROM OLD.frozen_native_write_claim
            OR NEW.submission_json IS DISTINCT FROM OLD.submission_json
            OR NEW.manifest_sha256 IS DISTINCT FROM OLD.manifest_sha256
            OR NEW.execution_id IS DISTINCT FROM OLD.execution_id
            OR NEW.principal IS DISTINCT FROM OLD.principal OR NEW.tenant_id IS DISTINCT FROM OLD.tenant_id THEN
            RAISE EXCEPTION 'Original frozen Stage write claim cannot be replaced';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.frozen_native_write_claim IS NOT NULL THEN
        IF OLD.cancel_requested OR OLD.terminal IS NOT NULL OR OLD.child_submission_started
            OR NEW.manifest_sha256 IS DISTINCT FROM OLD.manifest_sha256
            OR NEW.submission_json IS DISTINCT FROM OLD.submission_json
            OR NOT EXISTS (
                SELECT 1 FROM %1$I.stage_import_manifests m
                JOIN %1$I.stage_import_write_bindings b USING(import_id)
                JOIN %1$I.task_state_journal issued ON issued.query_id=m.execution_id
                JOIN %1$I.task_state_journal receipt ON receipt.query_id=issued.query_id
                    AND receipt.task_id=issued.task_id AND receipt.worker_id=issued.worker_id
                    AND receipt.coordinator_id=issued.coordinator_id
                    AND receipt.owner_incarnation=issued.owner_incarnation
                    AND receipt.owner_fencing_token=issued.owner_fencing_token
                WHERE m.import_id=NEW.import_id AND m.manifest_sha256=NEW.manifest_sha256
                    AND NOT m.aborted AND m.snapshot_version IS NULL
                    AND b.publication_mode='EXACT_VERSIONED'
                    AND b.child_execution_id=NEW.frozen_native_write_claim->>'childExecutionId'
                    AND b.binding_json->>'rowManifestSha256'=NEW.frozen_native_write_claim->>'rowManifestSha256'
                    AND issued.event_id=(NEW.frozen_native_write_claim->>'readIssuanceId')::uuid
                    AND issued.state='SCHEDULED'
                    AND issued.task_id='stage-frozen-read-'||(issued.event_id::text)
                    AND receipt.state='FINISHED' AND receipt.frozen_stage_read_bytes IS NOT NULL
            ) THEN
            RAISE EXCEPTION 'Frozen Stage write claim lacks its original completed read';
        END IF;
    END IF;
    RETURN NEW;
END;
$body$
$definition$,owner_schema);
END;
$migration$;
CREATE TRIGGER protect_stage_frozen_native_write_claim BEFORE INSERT OR UPDATE ON stage_import_jobs
    FOR EACH ROW EXECUTE FUNCTION protect_stage_frozen_native_write_claim();
