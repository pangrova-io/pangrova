-- No provider objects exist for unsealed client metadata. Retain the original job ID
-- and expired commitment as a tombstone, while removing the pending path/version roster.
ALTER TABLE stage_import_jobs ADD COLUMN intake_closed_at timestamptz;
ALTER TABLE stage_import_jobs ADD CONSTRAINT stage_import_closed_intake CHECK (
    intake_closed_at IS NULL OR (
        NOT intake_sealed AND intake_source_count IS NOT NULL
        AND intake_closed_at >= created_at + interval '24 hours'
        AND NOT (submission_json ? 'selection')
    )
);
CREATE INDEX stage_import_draft_expiration ON stage_import_jobs (created_at,import_id)
    WHERE NOT intake_sealed AND intake_closed_at IS NULL;

CREATE OR REPLACE FUNCTION protect_stage_source_job() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    sealing boolean := false;
    discarding boolean := false;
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
        discarding := OLD.intake_closed_at IS NULL AND NEW.intake_closed_at IS NOT NULL;
        IF OLD.intake_closed_at IS NOT NULL AND ROW(OLD.intake_closed_at,OLD.submission_json)
            IS DISTINCT FROM ROW(NEW.intake_closed_at,NEW.submission_json) THEN
            RAISE EXCEPTION 'Stage intake terminal tombstone is immutable';
        END IF;
        IF discarding AND (OLD.intake_sealed OR NEW.intake_sealed
            OR OLD.intake_source_count IS NULL OR OLD.created_at > clock_timestamp() - interval '24 hours'
            OR NEW.submission_json IS DISTINCT FROM (OLD.submission_json - 'selection')
            OR NEW.next_poll_at <> 'infinity'::timestamptz) THEN
            RAISE EXCEPTION 'Stage intake can discard only its expired unsealed selection';
        END IF;
        IF sealing AND (OLD.intake_closed_at IS NOT NULL
            OR OLD.created_at <= clock_timestamp() - interval '24 hours') THEN
            RAISE EXCEPTION 'Stage intake was terminally discarded';
        END IF;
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
        OR (NOT sealing AND NOT discarding AND OLD.submission_json IS DISTINCT FROM NEW.submission_json)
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


CREATE OR REPLACE FUNCTION protect_stage_import_intake_page() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    job stage_import_jobs%ROWTYPE;
BEGIN
    IF TG_OP = 'DELETE' THEN
        SELECT * INTO job FROM stage_import_jobs WHERE import_id=OLD.import_id FOR UPDATE;
        IF NOT FOUND OR job.intake_sealed OR job.intake_closed_at IS NULL THEN
            RAISE EXCEPTION 'Only terminally discarded Stage intake pages can be removed';
        END IF;
        RETURN OLD;
    END IF;
    IF TG_OP <> 'INSERT' THEN
        RAISE EXCEPTION 'Stage intake page is immutable';
    END IF;
    SELECT * INTO job FROM stage_import_jobs WHERE import_id=NEW.import_id FOR UPDATE;
    IF NOT FOUND OR job.intake_sealed OR job.intake_source_count IS NULL OR job.intake_closed_at IS NOT NULL
        OR job.created_at <= clock_timestamp() - interval '24 hours'
        OR NEW.ordinal >= (job.intake_source_count + 127) / 128
        OR jsonb_typeof(NEW.page_json->'sources') IS DISTINCT FROM 'array'
        OR NEW.page_json->>'mode' IS DISTINCT FROM job.submission_json#>>'{selection,mode}'
        OR jsonb_array_length(NEW.page_json->'sources') <> least(128,job.intake_source_count - NEW.ordinal * 128) THEN
        RAISE EXCEPTION 'Stage intake page lacks an open original draft';
    END IF;
    RETURN NEW;
END;
$$;
