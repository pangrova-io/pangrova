-- Generic query pruning cannot forget the only original FILE read while its
-- exact Stage still owns the frozen row selection. Stage publication or abort
-- is the lifecycle boundary; application retry cannot create a replacement.
DO $migration$
DECLARE owner_schema TEXT := current_schema();
BEGIN
    EXECUTE format($definition$
CREATE FUNCTION %1$I.preserve_open_stage_frozen_read_evidence() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM %1$I.stage_import_manifests manifest
        JOIN %1$I.stage_import_write_bindings binding ON binding.import_id=manifest.import_id
        WHERE manifest.execution_id=OLD.query_id AND NOT manifest.aborted
            AND manifest.snapshot_version IS NULL AND binding.publication_mode='EXACT_VERSIONED'
    ) THEN
        RETURN NULL;
    END IF;
    RETURN OLD;
END;
$$;

CREATE TRIGGER preserve_open_stage_frozen_read_evidence
    BEFORE DELETE ON %1$I.task_state_journal
    FOR EACH ROW WHEN (OLD.task_id LIKE 'stage-frozen-read-%%' AND OLD.query_id LIKE 'stage-import:%%')
    EXECUTE FUNCTION %1$I.preserve_open_stage_frozen_read_evidence();
$definition$,owner_schema);
END;
$migration$;
