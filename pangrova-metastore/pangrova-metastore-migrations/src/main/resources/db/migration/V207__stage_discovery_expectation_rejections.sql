-- One typed Stage source selection. A rejected HEAD is neither a discovered
-- source, a physical copy, nor retirement evidence.
CREATE TABLE stage_import_discovery_rejections (
    import_id UUID PRIMARY KEY REFERENCES stage_import_jobs(import_id),
    relative_path TEXT NOT NULL CHECK (octet_length(relative_path) BETWEEN 1 AND 4096),
    expected_version TEXT NOT NULL CHECK (octet_length(expected_version) BETWEEN 1 AND 4096
        AND expected_version <> 'null'),
    expected_size_bytes BIGINT NOT NULL CHECK (expected_size_bytes >= 0),
    observed_version TEXT NOT NULL CHECK (octet_length(observed_version) BETWEEN 1 AND 4096
        AND observed_version <> 'null'),
    observed_size_bytes BIGINT NOT NULL CHECK (observed_size_bytes >= 0),
    observed_etag TEXT NOT NULL CHECK (octet_length(observed_etag) <= 4096),
    observed_source_sha256 CHAR(64) NOT NULL CHECK (observed_source_sha256 ~ '^[a-f0-9]{64}$'),
    failure_code TEXT GENERATED ALWAYS AS (CASE WHEN expected_version <> observed_version
        THEN 'STAGE_SOURCE_VERSION_CHANGED' ELSE 'STAGE_SOURCE_SIZE_MISMATCH' END) STORED,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CHECK (expected_version <> observed_version OR expected_size_bytes <> observed_size_bytes)
);

-- The original typed source selection and positively discovered identities
-- are independent durable facts. New intents have one shape; obsolete
-- prototype representations are not converted or interpreted.
CREATE FUNCTION require_stage_source_selection(submission JSONB) RETURNS TEXT
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    selection JSONB := submission->'selection';
    mode TEXT := selection->>'mode';
    source JSONB;
BEGIN
    IF jsonb_typeof(selection) IS DISTINCT FROM 'object'
        OR submission ? 'relativePaths' OR submission ? 'expectedSources'
        OR mode IS NULL OR mode NOT IN ('DISCOVER_CURRENT','EXPECTED_EXACT')
        OR (SELECT count(*) FROM jsonb_object_keys(selection)) <> 2
        OR jsonb_typeof(selection->'sources') IS DISTINCT FROM 'array'
        OR jsonb_array_length(selection->'sources') NOT BETWEEN 1 AND 4096 THEN
        RAISE EXCEPTION 'Stage import requires one typed source selection';
    END IF;
    FOR source IN SELECT value FROM jsonb_array_elements(selection->'sources') LOOP
        IF jsonb_typeof(source) IS DISTINCT FROM 'object'
            OR (SELECT count(*) FROM jsonb_object_keys(source)) <> 3
            OR jsonb_typeof(source->'relativePath') IS DISTINCT FROM 'string'
            OR octet_length(source->>'relativePath') NOT BETWEEN 1 AND 4096 THEN
            RAISE EXCEPTION 'Stage import source selection is malformed';
        END IF;
        IF mode='DISCOVER_CURRENT' THEN
            IF source->'immutableVersionId' IS DISTINCT FROM 'null'::jsonb
                OR source->'sizeBytes' IS DISTINCT FROM 'null'::jsonb THEN
                RAISE EXCEPTION 'Current Stage discovery cannot contain an expected version';
            END IF;
        ELSE
            IF jsonb_typeof(source->'immutableVersionId') IS DISTINCT FROM 'string'
                OR octet_length(source->>'immutableVersionId') NOT BETWEEN 1 AND 4096
                OR source->>'immutableVersionId'='null'
                OR jsonb_typeof(source->'sizeBytes') IS DISTINCT FROM 'number'
                OR (source->>'sizeBytes')::NUMERIC NOT BETWEEN 0 AND 9223372036854775807
                OR trunc((source->>'sizeBytes')::NUMERIC)<>(source->>'sizeBytes')::NUMERIC THEN
                RAISE EXCEPTION 'Expected Stage source requires an immutable version and size';
            END IF;
        END IF;
    END LOOP;
    IF (SELECT count(DISTINCT value->>'relativePath') FROM jsonb_array_elements(selection->'sources'))
        <> jsonb_array_length(selection->'sources') THEN
        RAISE EXCEPTION 'Stage import requires distinct source paths';
    END IF;
    RETURN mode;
END;
$$;

-- The application holds the current execution owner fence before recording
-- the actual scoped immutable HEAD. Rejection and logical failure are atomic.
CREATE FUNCTION retain_stage_discovery_rejection() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    job stage_import_jobs%ROWTYPE;
BEGIN
    IF TG_OP <> 'INSERT' THEN
        RAISE EXCEPTION 'Stage discovery rejection is immutable';
    END IF;
    SELECT * INTO job FROM stage_import_jobs WHERE import_id=NEW.import_id FOR UPDATE;
    IF NOT FOUND OR job.terminal IS NOT NULL OR job.cancel_requested OR job.child_submission_started
        OR job.manifest_sha256 IS NOT NULL
        OR job.submission_json#>>'{selection,mode}' IS DISTINCT FROM 'EXPECTED_EXACT'
        OR EXISTS (SELECT 1 FROM stage_import_manifests WHERE import_id=NEW.import_id)
        OR EXISTS (SELECT 1 FROM stage_import_job_discovery
            WHERE import_id=NEW.import_id AND relative_path=NEW.relative_path) THEN
        RAISE EXCEPTION 'Stage discovery rejection requires an open expected source intent';
    END IF;
    IF (SELECT count(*) FROM jsonb_array_elements(job.submission_json#>'{selection,sources}') expected
        WHERE expected = jsonb_build_object('relativePath',NEW.relative_path,
            'immutableVersionId',NEW.expected_version,'sizeBytes',NEW.expected_size_bytes)) <> 1 THEN
        RAISE EXCEPTION 'Stage discovery rejection differs from its original expected source';
    END IF;
    UPDATE stage_import_jobs SET terminal='ABORTED' WHERE import_id=NEW.import_id;
    RETURN NEW;
END;
$$;
CREATE TRIGGER retain_stage_discovery_rejection BEFORE INSERT OR UPDATE OR DELETE
    ON stage_import_discovery_rejections FOR EACH ROW EXECUTE FUNCTION retain_stage_discovery_rejection();
CREATE TRIGGER protect_stage_discovery_rejection_truncate BEFORE TRUNCATE
    ON stage_import_discovery_rejections FOR EACH STATEMENT EXECUTE FUNCTION reject_managed_file_evidence_mutation();

CREATE FUNCTION protect_stage_source_job() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        PERFORM require_stage_source_selection(NEW.submission_json);
        RETURN NEW;
    END IF;
    IF TG_OP='DELETE' OR ROW(OLD.import_id,OLD.tenant_id,OLD.principal,OLD.execution_id,OLD.submission_json)
        IS DISTINCT FROM ROW(NEW.import_id,NEW.tenant_id,NEW.principal,NEW.execution_id,NEW.submission_json)
        OR (OLD.cancel_requested AND NOT NEW.cancel_requested)
        OR (OLD.child_submission_started AND NOT NEW.child_submission_started)
        OR (OLD.manifest_sha256 IS NOT NULL AND ROW(OLD.manifest_sha256,OLD.discovered_at)
            IS DISTINCT FROM ROW(NEW.manifest_sha256,NEW.discovered_at))
        OR (OLD.terminal IS NOT NULL AND ROW(OLD.terminal,OLD.cancel_requested,OLD.manifest_sha256,
             OLD.discovered_at,OLD.child_submission_started)
            IS DISTINCT FROM ROW(NEW.terminal,NEW.cancel_requested,NEW.manifest_sha256,
             NEW.discovered_at,NEW.child_submission_started))
        OR EXISTS (SELECT 1 FROM stage_import_discovery_rejections WHERE import_id=OLD.import_id) THEN
        RAISE EXCEPTION 'Stage exact source intent or terminal discovery cannot be changed';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER protect_stage_source_job BEFORE INSERT OR UPDATE OR DELETE ON stage_import_jobs
    FOR EACH ROW EXECUTE FUNCTION protect_stage_source_job();
CREATE TRIGGER protect_stage_source_job_truncate BEFORE TRUNCATE ON stage_import_jobs
    FOR EACH STATEMENT EXECUTE FUNCTION reject_managed_file_evidence_mutation();

CREATE FUNCTION protect_stage_source_discovery() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    job stage_import_jobs%ROWTYPE;
    mode TEXT;
BEGIN
    IF TG_OP<>'INSERT' THEN
        RAISE EXCEPTION 'Stage source discovery is immutable';
    END IF;
    SELECT * INTO job FROM stage_import_jobs WHERE import_id=NEW.import_id FOR UPDATE;
    IF NOT FOUND OR job.terminal IS NOT NULL OR job.cancel_requested OR job.manifest_sha256 IS NOT NULL
        OR NEW.source_json->>'relativePath' IS DISTINCT FROM NEW.relative_path
        OR jsonb_typeof(NEW.source_json->'immutableVersion') IS DISTINCT FROM 'string'
        OR NEW.source_json->>'immutableVersion' IN ('','null')
        OR jsonb_typeof(NEW.source_json->'sizeBytes') IS DISTINCT FROM 'number'
        OR (NEW.source_json->>'sizeBytes')::NUMERIC NOT BETWEEN 0 AND 9223372036854775807 THEN
        RAISE EXCEPTION 'Stage source discovery requires an open original intent';
    END IF;
    mode := job.submission_json#>>'{selection,mode}';
    IF mode IS NULL OR mode NOT IN ('DISCOVER_CURRENT','EXPECTED_EXACT') THEN
        RAISE EXCEPTION 'Stage source discovery lacks its typed selection';
    END IF;
    IF (SELECT count(*) FROM jsonb_array_elements(job.submission_json#>'{selection,sources}') requested
        WHERE requested->>'relativePath'=NEW.relative_path AND
            (mode='DISCOVER_CURRENT' OR (requested->>'immutableVersionId'=NEW.source_json->>'immutableVersion'
                AND requested->'sizeBytes'=NEW.source_json->'sizeBytes'))) <> 1 THEN
        RAISE EXCEPTION 'Stage discovery differs from its exact source selection';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER protect_stage_source_discovery BEFORE INSERT OR UPDATE OR DELETE
    ON stage_import_job_discovery FOR EACH ROW EXECUTE FUNCTION protect_stage_source_discovery();
CREATE TRIGGER protect_stage_source_discovery_truncate BEFORE TRUNCATE ON stage_import_job_discovery
    FOR EACH STATEMENT EXECUTE FUNCTION reject_managed_file_evidence_mutation();

-- A public job cannot enter the existing physical V160 state before its
-- matching positive discovery is sealed. Private V160 work has no public job.
CREATE FUNCTION require_stage_source_manifest() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    job stage_import_jobs%ROWTYPE;
BEGIN
    SELECT * INTO job FROM stage_import_jobs WHERE import_id=NEW.import_id FOR UPDATE;
    IF FOUND THEN
        IF job.submission_json#>>'{selection,mode}' IS NULL
            OR job.submission_json#>>'{selection,mode}' NOT IN ('DISCOVER_CURRENT','EXPECTED_EXACT')
            OR job.manifest_sha256 IS DISTINCT FROM NEW.manifest_sha256::TEXT
            OR job.discovered_at IS NULL OR job.tenant_id<>NEW.tenant_id OR job.execution_id<>NEW.execution_id
            OR EXISTS (SELECT 1 FROM stage_import_discovery_rejections WHERE import_id=NEW.import_id) THEN
            RAISE EXCEPTION 'Stage public manifest lacks its sealed source selection';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER require_stage_source_manifest BEFORE INSERT ON stage_import_manifests
    FOR EACH ROW EXECUTE FUNCTION require_stage_source_manifest();
