-- A draft occupies the original import identity but cannot enter V165 discovery until sealed.
ALTER TABLE stage_import_jobs
    ADD COLUMN intake_sealed boolean NOT NULL DEFAULT true,
    ADD COLUMN intake_source_count integer,
    ADD COLUMN intake_selection_sha256 text,
    ADD CONSTRAINT stage_import_intake_header CHECK (
        (intake_source_count IS NULL AND intake_selection_sha256 IS NULL AND intake_sealed)
        OR (intake_source_count IS NOT NULL AND intake_selection_sha256 IS NOT NULL
            AND intake_source_count BETWEEN 1 AND 4096
            AND intake_selection_sha256 ~ '^[0-9a-f]{64}$'
            AND (intake_sealed OR (next_poll_at = 'infinity'::timestamptz
                                 AND discovered_at IS NULL AND manifest_sha256 IS NULL
                                 AND terminal IS NULL AND NOT cancel_requested AND NOT child_submission_started)))
    );

CREATE TABLE stage_import_job_intake_pages (
    import_id uuid NOT NULL REFERENCES stage_import_jobs(import_id) ON DELETE CASCADE,
    ordinal integer NOT NULL CHECK (ordinal BETWEEN 0 AND 31),
    page_json jsonb NOT NULL CHECK (jsonb_typeof(page_json) = 'object'),
    PRIMARY KEY (import_id, ordinal)
);

CREATE OR REPLACE FUNCTION protect_stage_source_job() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    sealing boolean := false;
BEGIN
    IF TG_OP='INSERT' THEN
        PERFORM require_stage_source_selection(NEW.submission_json);
        RETURN NEW;
    END IF;
    IF TG_OP='UPDATE' THEN
        IF ROW(OLD.intake_source_count,OLD.intake_selection_sha256)
            IS DISTINCT FROM ROW(NEW.intake_source_count,NEW.intake_selection_sha256)
            OR (OLD.intake_sealed AND NOT NEW.intake_sealed) THEN
            RAISE EXCEPTION 'Stage intake header is immutable';
        END IF;
        sealing := NOT OLD.intake_sealed AND NEW.intake_sealed;
        IF sealing THEN
            PERFORM require_stage_source_selection(NEW.submission_json);
            IF (OLD.submission_json - 'selection') IS DISTINCT FROM (NEW.submission_json - 'selection')
                OR OLD.submission_json#>>'{selection,mode}' IS DISTINCT FROM NEW.submission_json#>>'{selection,mode}'
                OR NEW.submission_json#>'{selection,sources}' IS DISTINCT FROM (
                    SELECT jsonb_agg(source ORDER BY page.ordinal, item.position)
                    FROM stage_import_job_intake_pages page
                    CROSS JOIN LATERAL jsonb_array_elements(page.page_json->'sources')
                        WITH ORDINALITY AS item(source,position)
                    WHERE page.import_id=OLD.import_id
                )
                OR jsonb_array_length(NEW.submission_json#>'{selection,sources}') <> OLD.intake_source_count
                OR NEW.discovered_at IS NOT NULL OR NEW.cancel_requested OR NEW.child_submission_started
                OR NEW.terminal IS NOT NULL THEN
                RAISE EXCEPTION 'Stage intake cannot seal a different original submission';
            END IF;
        END IF;
    END IF;
    IF TG_OP='DELETE' OR ROW(OLD.import_id,OLD.tenant_id,OLD.principal,OLD.execution_id)
        IS DISTINCT FROM ROW(NEW.import_id,NEW.tenant_id,NEW.principal,NEW.execution_id)
        OR (NOT sealing AND OLD.submission_json IS DISTINCT FROM NEW.submission_json)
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

CREATE OR REPLACE FUNCTION protect_stage_source_discovery() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    job stage_import_jobs%ROWTYPE;
    mode TEXT;
BEGIN
    IF TG_OP<>'INSERT' THEN
        RAISE EXCEPTION 'Stage source discovery is immutable';
    END IF;
    SELECT * INTO job FROM stage_import_jobs WHERE import_id=NEW.import_id FOR UPDATE;
    IF NOT FOUND OR NOT job.intake_sealed OR job.terminal IS NOT NULL OR job.cancel_requested OR job.manifest_sha256 IS NOT NULL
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

CREATE FUNCTION protect_stage_import_intake_page() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    job stage_import_jobs%ROWTYPE;
BEGIN
    IF TG_OP <> 'INSERT' THEN
        RAISE EXCEPTION 'Stage intake page is immutable';
    END IF;
    SELECT * INTO job FROM stage_import_jobs WHERE import_id=NEW.import_id FOR UPDATE;
    IF NOT FOUND OR job.intake_sealed OR job.intake_source_count IS NULL
        OR NEW.ordinal >= (job.intake_source_count + 127) / 128
        OR jsonb_typeof(NEW.page_json->'sources') IS DISTINCT FROM 'array'
        OR NEW.page_json->>'mode' IS DISTINCT FROM job.submission_json#>>'{selection,mode}'
        OR jsonb_array_length(NEW.page_json->'sources') <> least(128,job.intake_source_count - NEW.ordinal * 128) THEN
        RAISE EXCEPTION 'Stage intake page lacks an open original draft';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER protect_stage_import_intake_page BEFORE INSERT OR UPDATE OR DELETE ON stage_import_job_intake_pages
    FOR EACH ROW EXECUTE FUNCTION protect_stage_import_intake_page();
CREATE TRIGGER protect_stage_import_intake_page_truncate BEFORE TRUNCATE ON stage_import_job_intake_pages
    FOR EACH STATEMENT EXECUTE FUNCTION reject_managed_file_evidence_mutation();
