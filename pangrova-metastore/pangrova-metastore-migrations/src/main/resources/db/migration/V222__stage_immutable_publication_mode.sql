-- The immutable Stage submission/manifest JSON is the single publication-mode authority.
-- Never infer or backfill a missing historical mode, and never retire a historical root here.
-- Upgrade must occur after outstanding pre-mode Stage work has drained under its original runtime.
LOCK TABLE stage_import_jobs, stage_import_manifests, stage_import_copy_admissions, stage_import_write_bindings
    IN SHARE ROW EXCLUSIVE MODE;

CREATE FUNCTION stage_import_publication_mode(document JSONB) RETURNS TEXT
LANGUAGE SQL IMMUTABLE STRICT AS $$
    SELECT CASE WHEN jsonb_typeof(document->'publicationMode')='string'
        AND document->>'publicationMode' IN ('GOVERNED_CONTENT','EXACT_VERSIONED')
        THEN document->>'publicationMode' END
$$;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM stage_import_jobs job
        WHERE job.terminal IS NULL AND stage_import_publication_mode(job.submission_json) IS NULL
    ) OR EXISTS (
        SELECT 1 FROM stage_import_manifests manifest
        LEFT JOIN stage_import_jobs job ON job.import_id=manifest.import_id
        WHERE NOT manifest.aborted AND manifest.snapshot_version IS NULL
          AND (stage_import_publication_mode(manifest.manifest_json) IS NULL
               OR (job.import_id IS NOT NULL AND stage_import_publication_mode(job.submission_json)
                    IS DISTINCT FROM stage_import_publication_mode(manifest.manifest_json)))
    ) OR EXISTS (
        SELECT 1 FROM stage_import_copy_admissions attempt
        JOIN stage_import_manifests manifest ON manifest.import_id=attempt.import_id
        LEFT JOIN stage_import_jobs job ON job.import_id=manifest.import_id
        WHERE (attempt.closed_result_sha256 IS NULL OR (NOT manifest.aborted AND manifest.snapshot_version IS NULL))
          AND (stage_import_publication_mode(manifest.manifest_json) IS NULL
               OR stage_import_publication_mode(attempt.attempt_json)
                    IS DISTINCT FROM stage_import_publication_mode(manifest.manifest_json)
               OR (job.import_id IS NOT NULL AND stage_import_publication_mode(job.submission_json)
                    IS DISTINCT FROM stage_import_publication_mode(manifest.manifest_json)))
    ) OR EXISTS (
        SELECT 1 FROM stage_import_write_bindings binding
        JOIN stage_import_manifests manifest ON manifest.import_id=binding.import_id
        WHERE NOT manifest.aborted AND manifest.snapshot_version IS NULL
          AND binding.publication_mode IS DISTINCT FROM stage_import_publication_mode(manifest.manifest_json)
    ) THEN
        RAISE EXCEPTION 'Unresolved Stage work has no single immutable publication mode; drain it before upgrade';
    END IF;
END
$$;

CREATE FUNCTION require_stage_job_publication_mode() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF stage_import_publication_mode(NEW.submission_json) IS NULL THEN
        RAISE EXCEPTION 'Stage submission requires an explicit publication mode';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER require_stage_job_publication_mode BEFORE INSERT ON stage_import_jobs
    FOR EACH ROW EXECUTE FUNCTION require_stage_job_publication_mode();

CREATE FUNCTION require_stage_manifest_publication_mode() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE mode TEXT;
DECLARE submission JSONB;
BEGIN
    mode := stage_import_publication_mode(NEW.manifest_json);
    IF mode IS NULL THEN
        RAISE EXCEPTION 'Stage manifest requires an explicit publication mode';
    END IF;
    SELECT submission_json INTO submission FROM stage_import_jobs WHERE import_id=NEW.import_id FOR UPDATE;
    IF FOUND AND stage_import_publication_mode(submission) IS DISTINCT FROM mode THEN
        RAISE EXCEPTION 'Stage manifest publication mode differs from its original submission';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER require_stage_manifest_publication_mode BEFORE INSERT ON stage_import_manifests
    FOR EACH ROW EXECUTE FUNCTION require_stage_manifest_publication_mode();

CREATE FUNCTION require_stage_attempt_publication_mode() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE mode TEXT;
BEGIN
    SELECT stage_import_publication_mode(manifest_json) INTO mode
    FROM stage_import_manifests WHERE import_id=NEW.import_id FOR SHARE;
    IF mode IS NULL OR stage_import_publication_mode(NEW.attempt_json) IS DISTINCT FROM mode THEN
        RAISE EXCEPTION 'Stage attempt publication mode differs from its immutable manifest';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER require_stage_attempt_publication_mode BEFORE INSERT ON stage_import_copy_admissions
    FOR EACH ROW EXECUTE FUNCTION require_stage_attempt_publication_mode();

CREATE FUNCTION require_stage_write_publication_mode() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE mode TEXT;
BEGIN
    SELECT stage_import_publication_mode(manifest_json) INTO mode
    FROM stage_import_manifests WHERE import_id=NEW.import_id FOR SHARE;
    IF mode IS NULL OR NEW.publication_mode IS DISTINCT FROM mode THEN
        RAISE EXCEPTION 'Stage write intent publication mode differs from its immutable manifest';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER require_stage_write_publication_mode BEFORE INSERT ON stage_import_write_bindings
    FOR EACH ROW EXECUTE FUNCTION require_stage_write_publication_mode();
