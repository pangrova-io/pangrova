-- A successful current HEAD without immutable identity is an observation, not
-- a discovered source, source absence, physical drain or cleanup evidence.
-- Preserve every original exact mismatch row and its derived failure code.
ALTER TABLE stage_import_discovery_rejections
    ALTER COLUMN expected_version DROP NOT NULL,
    ALTER COLUMN expected_size_bytes DROP NOT NULL,
    ALTER COLUMN observed_version DROP NOT NULL,
    ALTER COLUMN observed_source_sha256 DROP NOT NULL,
    ALTER COLUMN failure_code DROP EXPRESSION,
    ALTER COLUMN failure_code SET NOT NULL,
    ADD CONSTRAINT stage_discovery_rejection_evidence_shape CHECK (
        (expected_version IS NULL) = (expected_size_bytes IS NULL)
        AND (
            (observed_version IS NULL AND observed_source_sha256 IS NULL
                AND failure_code = 'STAGE_SOURCE_IMMUTABLE_VERSION_UNAVAILABLE')
            OR (observed_version IS NOT NULL AND observed_source_sha256 IS NOT NULL
                AND expected_version IS NOT NULL AND expected_size_bytes IS NOT NULL
                AND ((expected_version <> observed_version AND failure_code = 'STAGE_SOURCE_VERSION_CHANGED')
                    OR (expected_version = observed_version AND expected_size_bytes <> observed_size_bytes
                        AND failure_code = 'STAGE_SOURCE_SIZE_MISMATCH')))
        )
    );

CREATE OR REPLACE FUNCTION retain_stage_discovery_rejection() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    job stage_import_jobs%ROWTYPE;
BEGIN
    IF TG_OP <> 'INSERT' THEN
        RAISE EXCEPTION 'Stage discovery rejection is immutable';
    END IF;
    SELECT * INTO job FROM stage_import_jobs WHERE import_id=NEW.import_id FOR UPDATE;
    IF NOT FOUND OR job.terminal IS NOT NULL OR job.cancel_requested OR job.child_submission_started
        OR job.manifest_sha256 IS NOT NULL
        OR job.submission_json#>>'{selection,mode}' IS NULL
        OR job.submission_json#>>'{selection,mode}' NOT IN ('DISCOVER_CURRENT','EXPECTED_EXACT')
        OR EXISTS (SELECT 1 FROM stage_import_manifests WHERE import_id=NEW.import_id)
        OR EXISTS (SELECT 1 FROM stage_import_job_discovery
            WHERE import_id=NEW.import_id AND relative_path=NEW.relative_path) THEN
        RAISE EXCEPTION 'Stage discovery rejection requires an open original source intent';
    END IF;
    IF (SELECT count(*) FROM jsonb_array_elements(job.submission_json#>'{selection,sources}') expected
        WHERE expected = jsonb_build_object('relativePath',NEW.relative_path,
            'immutableVersionId',NEW.expected_version,'sizeBytes',NEW.expected_size_bytes)) <> 1 THEN
        RAISE EXCEPTION 'Stage discovery rejection differs from its original requested source';
    END IF;
    UPDATE stage_import_jobs SET terminal='ABORTED' WHERE import_id=NEW.import_id;
    RETURN NEW;
END;
$$;
